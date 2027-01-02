use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_box_setup::act::*;
use cairn_box_setup::erase::AnswerBy;
use cairn_box_setup::*;
use cairn_common::operator_act::{Audience, Challenge, OperatorActType};
use cairn_common::security_key::RP_ID;
use cairn_db::storage::box_setups::{self, BoxSetup, ChallengeFor, ClosedReason, SetupState};
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, CeremonyContext, CeremonyId, CeremonyPurpose, CeremonySigner, NewCeremony,
};
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_db::storage::LocalDb;
use cairn_db::turso::Value;
use cairn_secret_store::box_setup_custody::{FileMarks, Machine};
use cairn_secret_store::custody::{KeyCustody, MemoryCustody};
use cairn_secret_store::SealedFileStore;
use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::oneshot;

use crate::host::Pause;
use crate::*;

const START: i64 = 1_800_000_000_000;
const HOUR: i64 = 60 * 60 * 1000;
const GRANT: &str = "grant-sentinel-5d1c7e";

struct FakeMachine {
    boot: Mutex<String>,
    now: AtomicI64,
    since_boot: AtomicI64,
}

impl Machine for FakeMachine {
    fn boot_id(&self) -> Option<String> {
        Some(self.boot.lock().unwrap().clone())
    }

    fn marks(&self, file: &std::fs::File) -> Option<FileMarks> {
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&file.metadata().ok()?);
        #[cfg(not(unix))]
        let inode = file.metadata().ok()?.len();
        Some(FileMarks { inode, born_ns: 1 })
    }

    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }

    fn ms_since_boot(&self) -> Option<i64> {
        Some(self.since_boot.load(Ordering::SeqCst))
    }
}

fn pause() -> (Pause, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (reached, wait) = oneshot::channel();
    let (go_on, resumed) = oneshot::channel();
    ((reached, resumed), wait, go_on)
}

#[derive(Default)]
struct Grants {
    issued: Mutex<Vec<GrantRequest>>,
    refuse: Mutex<Option<GrantRefused>>,
    hold: Mutex<Option<Pause>>,
}

#[async_trait::async_trait]
impl GrantIssuer for Grants {
    async fn issue(&self, request: GrantRequest) -> Result<Ticket, GrantRefused> {
        let hold = self.hold.lock().unwrap().take();
        if let Some((reached, go_on)) = hold {
            reached.send(()).unwrap();
            go_on.await.unwrap();
        }
        if let Some(refusal) = self.refuse.lock().unwrap().clone() {
            return Err(refusal);
        }
        self.issued.lock().unwrap().push(request);
        Ok(Ticket::new(GRANT.into()))
    }
}

fn identity() -> Identity {
    let cert = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
    Identity::new(
        cert.cert.der().clone(),
        rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
    )
}

fn removal() -> RemovalOrder {
    RemovalOrder {
        operation_id: "removal-1".into(),
        principal: cairn_common::identity::PrincipalRef::Machine {
            device_id: "runner".into(),
        },
        provenance: "box setup approval".into(),
        operator: true,
        acknowledged: true,
    }
}

fn in_time() -> AnswerBy {
    AnswerBy::within(Duration::from_secs(60))
}

fn approval_key(byte: u8) -> wire::PinnedKey {
    wire::PinnedKey::SecurityKey {
        credential_id: vec![byte; 32],
        key: cairn_common::security_key::PublicKey::Ed25519 { x: [byte; 32] },
    }
}

async fn enroll(db: &LocalDb, byte: u8) {
    let key = cairn_common::security_key::PublicKey::Ed25519 { x: [byte; 32] };
    db.execute(
        "INSERT OR IGNORE INTO security_keys (id,kind,installation_id,credential_scope,label,         credential_id,public_key_cose,algorithm,rp_id,sign_count,attestation_format,aaguid,         state,created_at_ms,activated_at_ms) VALUES (?1,'fido2','installation-1','desktop',         'key',?2,?3,'ed25519',?4,0,'none',?5,'active',1,1)",
        vec![
            Value::Text(format!(
                "security-key:sk_{}",
                format!("{byte:02x}").repeat(16)
            )),
            Value::Blob(vec![byte; 32]),
            Value::Blob(key.to_cose()),
            Value::Text(RP_ID.into()),
            Value::Blob(vec![0; 16]),
        ],
    )
    .await
    .unwrap();
}

async fn revoke_keys(db: &LocalDb) {
    db.execute(
        "UPDATE security_keys SET state='revoked',revoked_at_ms=2 WHERE state='active'",
        (),
    )
    .await
    .unwrap();
}

fn scope() -> SecurityKeyScope {
    SecurityKeyScope::new("installation-1", "desktop").unwrap()
}

struct Rig {
    _dir: Option<tempfile::TempDir>,
    home: PathBuf,
    key: Arc<dyn KeyCustody>,
    machine: Arc<FakeMachine>,
    grants: Arc<Grants>,
    orchestrator: Identity,
    host: Host,
}

async fn host(
    home: &Path,
    key: &Arc<dyn KeyCustody>,
    machine: &Arc<FakeMachine>,
    grants: Arc<dyn GrantIssuer>,
) -> Host {
    let db = LocalDb::open_migrated_for_test(home.join("cairn.db"))
        .await
        .unwrap();
    let store = SealedFileStore::open(home, key.clone(), Duration::from_secs(10));
    Host::new(
        Arc::new(db),
        Arc::new(store.box_setup_custody(machine.clone())),
        scope(),
        grants,
    )
}

impl Rig {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().to_path_buf();
        Self {
            _dir: Some(dir),
            ..Self::at(home, Arc::new(MemoryCustody::new())).await
        }
    }

    async fn at(home: PathBuf, key: Arc<dyn KeyCustody>) -> Self {
        let machine = Arc::new(FakeMachine {
            boot: Mutex::new("boot-1".into()),
            now: AtomicI64::new(START),
            since_boot: AtomicI64::new(24 * HOUR),
        });
        let grants = Arc::new(Grants::default());
        let host = host(&home, &key, &machine, grants.clone()).await;
        let db = LocalDb::open_migrated_for_test(home.join("cairn.db"))
            .await
            .unwrap();
        enroll(&db, 1).await;
        Self {
            _dir: None,
            home,
            key,
            machine,
            grants,
            orchestrator: identity(),
            host,
        }
    }

    async fn restart(&mut self) {
        self.host = host(&self.home, &self.key, &self.machine, self.grants.clone()).await;
    }

    fn reboot(&self) {
        *self.machine.boot.lock().unwrap() = "boot-2".into();
        self.machine.since_boot.store(0, Ordering::SeqCst);
    }

    // WHY: a negative step is someone setting the clock, which does not move the time since boot.
    fn advance(&self, by: i64) {
        self.machine.now.fetch_add(by, Ordering::SeqCst);
        self.machine
            .since_boot
            .fetch_add(by.max(0), Ordering::SeqCst);
    }

    async fn db(&self) -> LocalDb {
        LocalDb::open_migrated_for_test(self.home.join("cairn.db"))
            .await
            .unwrap()
    }

    async fn stick(&self) -> StickSeed {
        self.host
            .make_stick(vec![self.orchestrator.fingerprint()])
            .await
            .unwrap()
    }

    fn boot_box(&self, setup_id: &str, token: [u8; 32]) -> BoxPairing {
        BoxPairing::new(
            identity(),
            setup_id,
            &StickToken::new(token),
            vec![self.orchestrator.fingerprint()],
            approval_keys_digest("installation-1", &[approval_key(1)]).unwrap(),
        )
        .unwrap()
    }

    async fn pair(
        &self,
        id: &str,
        endpoint: &BoxPairing,
    ) -> Result<Session<DuplexStream>, HostError> {
        let (left, right) = duplex(4096);
        tokio::join!(
            self.host.pair(id, left, &self.orchestrator),
            endpoint.accept(right)
        )
        .0
    }

    async fn resume(
        &self,
        id: &str,
        endpoint: &BoxPairing,
    ) -> Result<Session<DuplexStream>, HostError> {
        let (left, right) = duplex(4096);
        tokio::join!(
            self.host.resume(id, left, &self.orchestrator),
            endpoint.accept(right)
        )
        .0
    }

    async fn paired(&self) -> (String, BoxPairing, Session<DuplexStream>) {
        let seed = self.stick().await;
        let endpoint = self.boot_box(&seed.setup_id, *seed.token.as_bytes());
        let session = self.pair(&seed.setup_id, &endpoint).await.unwrap();
        (seed.setup_id, endpoint, session)
    }

    async fn ready(&self) -> (String, BoxPairing, Session<DuplexStream>) {
        let (id, endpoint, session) = self.paired().await;
        self.host.ask_for_stick_removal(&id).await.unwrap();
        self.host
            .stick_removal_reported(&session.link)
            .await
            .unwrap();
        (id, endpoint, session)
    }

    async fn row(&self, id: &str) -> BoxSetup {
        self.host.stored(id).await.unwrap()
    }

    async fn link(&self, id: &str) -> SessionLink {
        SessionLink {
            setup_id: id.into(),
            connection: self.row(id).await.connection,
        }
    }

    async fn target(&self, id: &str, kind: ChallengeFor) -> Target {
        let challenge = [self.row(id).await.revision as u8; 32];
        self.host
            .challenged(&self.link(id).await, kind, challenge)
            .await
            .unwrap();
        Target {
            setup_id: id.into(),
            box_name: "halo2".into(),
            role: Role::Worker,
            box_pin: self.row(id).await.box_pin.unwrap(),
            box_challenge: challenge,
            route: Route::Tested,
            replaces: None,
        }
    }

    async fn install(&self, id: &str) -> SetupAct {
        SetupAct::Install {
            target: self.target(id, ChallengeFor::Install).await,
            image_channel: "stable".into(),
            image_version: "2027.1.0".into(),
            image_architecture: "amd64".into(),
            image_sequence: 4,
            image_digest: [8; 32],
            erase: vec![Disk {
                disk_use: DiskUse::System,
                model: "Disk A".into(),
                serial: "disk-a".into(),
                size_bytes: 1000,
                wwn: None,
            }],
        }
    }

    async fn join(&self, id: &str, replaces: Option<&str>) -> SetupAct {
        SetupAct::Join {
            target: Target {
                replaces: replaces.map(str::to_owned),
                ..self.target(id, ChallengeFor::Join).await
            },
            reported_image_version: "2027.1.0".into(),
            reported_image_digest: [8; 32],
            reported_system_disk: "disk-a".into(),
        }
    }

    async fn ceremony(&self, act: &SetupAct, spend: bool) -> Approval {
        let id = CeremonyId::mint();
        let opened = self.machine.now_ms() + 1;
        let encoded = act
            .encode(
                Audience {
                    installation_id: "installation-1",
                    rp_id: RP_ID,
                },
                Challenge {
                    nonce: id.as_str().as_bytes()[4..].try_into().unwrap(),
                    issued_at_ms: opened as u64,
                    expires_at_ms: opened as u64 + 120_000,
                },
            )
            .unwrap();
        let db = self.db().await;
        ceremonies::prepare(
            &db,
            &NewCeremony {
                id: id.clone(),
                scope: scope(),
                signer: CeremonySigner::SecurityKey,
                context: CeremonyContext::OperatorAct {
                    act_type: if act.is_install() {
                        OperatorActType::CairnosInstall
                    } else {
                        OperatorActType::CairnosJoin
                    },
                    version: u32::from(cairn_common::operator_act::VERSION),
                    command: APPROVE_COMMAND.into(),
                },
                client_data_hash: encoded.client_data_hash(),
                remote: None,
                created_at_ms: opened,
                expires_at_ms: opened + 120_000,
            },
        )
        .await
        .unwrap();
        if spend {
            let spent = id.clone();
            db.exclusive(move |conn| {
                let spent = spent.clone();
                Box::pin(async move {
                    ceremonies::consume_conn(
                        conn,
                        &scope(),
                        &spent,
                        CeremonyPurpose::OperatorAct,
                        opened + 1,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        }
        Approval {
            act: act.clone(),
            ceremony_id: id.as_str().into(),
            removal: act.target().replaces.as_ref().map(|_| removal()),
        }
    }

    async fn approve(&self, id: &str, act: &SetupAct) {
        let approval = self.ceremony(act, true).await;
        self.host.approved(id, approval).await.unwrap();
        if !act.is_install() {
            self.host.join_accepted(&self.link(id).await).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_wrong_token_changes_nothing_and_a_second_box_blocks_approval() {
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let other = rig.stick().await;
    let id = &seed.setup_id;
    let token = *seed.token.as_bytes();
    let before = rig.row(id).await;
    for (setup, token) in [
        (id, [1; 32]),
        (&other.setup_id, *other.token.as_bytes()),
        (&other.setup_id, token),
    ] {
        assert!(matches!(
            rig.pair(id, &rig.boot_box(setup, token)).await,
            Err(HostError::WrongToken)
        ));
        assert_eq!(rig.row(id).await, before);
    }

    let first = rig.boot_box(id, token);
    let session = rig.pair(id, &first).await.unwrap();
    let paired = rig.row(id).await;
    assert!(matches!(
        rig.pair(id, &rig.boot_box(id, [1; 32])).await,
        Err(HostError::WrongToken)
    ));
    assert_eq!(rig.row(id).await, paired);

    rig.host.ask_for_stick_removal(id).await.unwrap();
    rig.host
        .stick_removal_reported(&session.link)
        .await
        .unwrap();
    let act = rig.join(id, None).await;
    let approval = rig.ceremony(&act, true).await;
    for _ in 0..2 {
        assert!(matches!(
            rig.pair(id, &rig.boot_box(id, token)).await,
            Err(HostError::StickUsed)
        ));
    }
    assert!(
        rig.host
            .status(id)
            .await
            .unwrap()
            .another_box_tried_the_stick
    );
    assert_eq!(rig.row(id).await.box_pin, paired.box_pin);
    assert!(matches!(
        rig.host.approved(id, approval).await,
        Err(HostError::OtherBoxTried)
    ));
}

#[tokio::test]
async fn a_second_box_after_approval_stops_the_proceed_and_the_ticket() {
    let rig = Rig::new().await;
    for install in [true, false] {
        let seed = rig.stick().await;
        let id = &seed.setup_id;
        let token = *seed.token.as_bytes();
        let session = rig.pair(id, &rig.boot_box(id, token)).await.unwrap();
        rig.host.ask_for_stick_removal(id).await.unwrap();
        rig.host
            .stick_removal_reported(&session.link)
            .await
            .unwrap();
        let act = if install {
            rig.install(id).await
        } else {
            rig.join(id, None).await
        };
        rig.approve(id, &act).await;
        assert!(rig.pair(id, &rig.boot_box(id, token)).await.is_err());
        let refused = if install {
            rig.host.record_proceed(&session.link, in_time()).await
        } else {
            rig.host.ticket(&session.link).await.map(drop)
        };
        assert!(matches!(refused, Err(HostError::OtherBoxTried)));
    }
    assert!(rig.grants.issued.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_lost_acceptance_or_dropped_caller_pairs_once_with_one_pin() {
    for drop_caller in [false, true] {
        let rig = Rig::new().await;
        let seed = rig.stick().await;
        let id = &seed.setup_id;
        let endpoint = rig.boot_box(id, *seed.token.as_bytes());
        let (hold, reached, go_on) = pause();
        *rig.host.inner.between_writes.lock().unwrap() = Some(hold);
        let (left, right) = duplex(4096);
        let pairing = rig.host.pair(id, left, &rig.orchestrator);
        let accepting = endpoint.accept(right);
        tokio::pin!(pairing);
        {
            tokio::pin!(accepting);
            tokio::select! {
                _ = &mut pairing => panic!("the write is held"),
                _ = &mut accepting => panic!("nothing was accepted yet"),
                reached = reached => reached.unwrap(),
            }
        }
        if drop_caller {
            pairing.set(rig.host.pair("", duplex(1).0, &rig.orchestrator));
            go_on.send(()).unwrap();
        } else {
            go_on.send(()).unwrap();
            assert!(pairing.as_mut().await.is_err());
        }
        let paired = loop {
            let row = rig.row(id).await;
            if row.state == SetupState::Paired {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let session = rig.pair(id, &endpoint).await.unwrap();
        assert_eq!(Some(session.paired.pin().peer), paired.box_pin);
        let row = rig.row(id).await;
        assert_eq!(row.box_pin, paired.box_pin);
        assert!(!row.other_box_tried);
        rig.host.ask_for_stick_removal(id).await.unwrap();
        rig.host
            .stick_removal_reported(&session.link)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_setup_cancelled_or_expired_during_the_exchange_does_not_pair() {
    for expire in [false, true] {
        let rig = Rig::new().await;
        let seed = rig.stick().await;
        let id = &seed.setup_id;
        let offer = Offer {
            setup_id: id.clone(),
            token_digest: seed.token.digest(),
            box_pin: [3; 32],
        };
        let (hold, reached, go_on) = pause();
        *rig.host.inner.between_reads.lock().unwrap() = Some(hold);
        let (admitted, ()) = tokio::join!(rig.host.admit(id, offer), async {
            reached.await.unwrap();
            if expire {
                rig.advance(24 * HOUR);
            } else {
                rig.host.cancel(id).await.unwrap();
            }
            go_on.send(()).unwrap();
        });
        let reason = if expire {
            ClosedReason::Expired
        } else {
            ClosedReason::Cancelled
        };
        assert!(matches!(admitted, Err(HostError::NotOpen(Some(found))) if found == reason));
        assert_eq!(rig.row(id).await.box_pin, None);
    }
}

#[tokio::test]
async fn a_cancelled_expired_or_rebooted_stick_never_pairs() {
    for (case, reason) in [
        (0, ClosedReason::Cancelled),
        (1, ClosedReason::Expired),
        (2, ClosedReason::HostRestarted),
        (3, ClosedReason::ClockWentBack),
        (4, ClosedReason::CustodyLost),
    ] {
        let mut rig = Rig::new().await;
        let seed = rig.stick().await;
        let id = &seed.setup_id;
        match case {
            0 => rig.host.cancel(id).await.unwrap(),
            1 => rig.advance(24 * HOUR),
            2 => rig.reboot(),
            3 => rig.advance(-1),
            _ => std::fs::remove_file(rig.home.join("box-setup.sealed")).unwrap(),
        }
        rig.restart().await;
        assert!(matches!(
            rig.pair(id, &rig.boot_box(id, *seed.token.as_bytes())).await,
            Err(HostError::NotOpen(Some(found))) if found == reason
        ));
        let status = rig.host.status(id).await.unwrap();
        assert_eq!(status.closed_reason, Some(reason));
    }
}

#[tokio::test]
async fn a_stick_that_cannot_be_written_goes_all_the_way_to_a_ticket() {
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let id = &seed.setup_id;
    let drive = tempfile::tempdir().unwrap();
    let file = drive.path().join("seed");
    std::fs::write(&file, seed.token.as_bytes()).unwrap();
    let mut read_only = std::fs::metadata(&file).unwrap().permissions();
    read_only.set_readonly(true);
    std::fs::set_permissions(&file, read_only).unwrap();
    let read = || -> [u8; 32] { std::fs::read(&file).unwrap().try_into().unwrap() };

    let endpoint = rig.boot_box(id, read());
    let session = rig.pair(id, &endpoint).await.unwrap();
    let act = rig.install(id).await;
    let approval = rig.ceremony(&act, true).await;
    assert!(rig.host.approved(id, approval.clone()).await.is_err());
    rig.host.ask_for_stick_removal(id).await.unwrap();
    rig.host
        .stick_removal_reported(&session.link)
        .await
        .unwrap();
    rig.host.approved(id, approval).await.unwrap();
    rig.host
        .record_proceed(&session.link, in_time())
        .await
        .unwrap();
    rig.host.install_reported(&session.link).await.unwrap();
    let ticket = rig.host.ticket(&session.link).await.unwrap();
    assert_eq!(ticket.grant(), GRANT);
    rig.host.joined(id).await.unwrap();
    assert_eq!(rig.row(id).await.state, SetupState::Joined);
    assert!(rig.host.current(id).await.is_err());
    assert_eq!(&read(), seed.token.as_bytes());
}

#[tokio::test]
async fn a_cairn_restart_after_proceed_still_ends_in_one_ticket_without_a_second_signature() {
    let mut rig = Rig::new().await;
    let (id, endpoint, first) = rig.ready().await;
    let act = rig.install(&id).await;
    rig.approve(&id, &act).await;
    rig.host
        .record_proceed(&first.link, in_time())
        .await
        .unwrap();
    rig.restart().await;
    let session = rig.resume(&id, &endpoint).await.unwrap();
    assert!(matches!(
        rig.host.record_proceed(&session.link, in_time()).await,
        Err(HostError::WrongStep(SetupState::Proceeding))
    ));
    rig.host.install_reported(&session.link).await.unwrap();
    rig.host.ticket(&session.link).await.unwrap();
    let issued = rig.grants.issued.lock().unwrap().clone();
    assert_eq!(issued.len(), 1);
    assert_eq!(issued[0].act, act);
    assert_eq!(
        Some(issued[0].act.executor_id()),
        rig.row(&id).await.executor_id
    );
    assert_eq!(issued[0].lifetime, Duration::from_secs(3600));
}

#[tokio::test]
async fn a_reconnected_box_must_be_approved_again_if_it_was_never_told_to_proceed() {
    for again in [true, false] {
        let rig = Rig::new().await;
        let (id, endpoint, _) = rig.ready().await;
        let act = rig.join(&id, None).await;
        let old = rig.ceremony(&act, true).await;
        rig.host.approved(&id, old.clone()).await.unwrap();
        rig.advance(1000);
        let session = if again {
            rig.pair(&id, &endpoint).await
        } else {
            rig.resume(&id, &endpoint).await
        }
        .unwrap();
        assert!(matches!(
            rig.host.ticket(&session.link).await,
            Err(HostError::WrongStep(SetupState::Paired))
        ));
        assert!(matches!(
            rig.host.approved(&id, old).await,
            Err(HostError::ApprovalMismatch)
        ));
        let act = rig.join(&id, None).await;
        rig.approve(&id, &act).await;
        rig.host.ticket(&session.link).await.unwrap();
        rig.advance(2 * HOUR);
        assert!(matches!(
            rig.host.current(&id).await,
            Err(HostError::NotOpen(Some(ClosedReason::Idle)))
        ));
    }
}

#[tokio::test]
async fn an_earlier_open_connection_cannot_report_after_a_later_one() {
    let rig = Rig::new().await;
    let (id, endpoint, first) = rig.paired().await;
    let second = rig.resume(&id, &endpoint).await.unwrap();
    let replaced = |result: Result<(), HostError>| {
        assert!(matches!(result, Err(HostError::ConnectionReplaced)));
    };
    rig.host.ask_for_stick_removal(&id).await.unwrap();
    replaced(rig.host.stick_removal_reported(&first.link).await);
    rig.host.stick_removal_reported(&second.link).await.unwrap();
    let act = rig.install(&id).await;
    rig.approve(&id, &act).await;
    replaced(rig.host.record_proceed(&first.link, in_time()).await);
    rig.host
        .record_proceed(&second.link, in_time())
        .await
        .unwrap();
    replaced(rig.host.install_reported(&first.link).await);
    rig.host.install_reported(&second.link).await.unwrap();
    replaced(rig.host.ticket(&first.link).await.map(drop));
    assert!(rig.grants.issued.lock().unwrap().is_empty());
    rig.host.ticket(&second.link).await.unwrap();
}

#[tokio::test]
async fn a_box_that_reports_complete_without_its_own_approval_gets_no_ticket() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.ready().await;
    let (other, _other_endpoint, _) = rig.ready().await;
    let link = &session.link;
    assert!(rig.host.install_reported(link).await.is_err());
    assert!(rig.host.ticket(link).await.is_err());

    let act = rig.install(&id).await;
    let unspent = rig.ceremony(&act, false).await;
    let for_other = rig.ceremony(&rig.install(&other).await, true).await;
    let spent = rig.ceremony(&act, true).await;
    let mut other_role = act.clone();
    if let SetupAct::Install { target, .. } = &mut other_role {
        target.role = Role::OrchestratorLayout;
    }
    let swapped = Approval {
        act: other_role,
        ..spent.clone()
    };
    for wrong in [unspent, for_other, swapped] {
        assert!(matches!(
            rig.host.approved(&id, wrong).await,
            Err(HostError::ApprovalMismatch)
        ));
    }
    rig.host.approved(&id, spent).await.unwrap();
    assert!(matches!(
        rig.host.ticket(link).await,
        Err(HostError::WrongStep(SetupState::Approved))
    ));
    assert!(rig.host.install_reported(link).await.is_err());
    assert!(rig.grants.issued.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_join_gets_its_ticket_without_an_erase_step_and_a_refused_removal_gives_none() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.ready().await;
    let act = rig.join(&id, Some("exec-old")).await;
    let approval = rig.ceremony(&act, true).await;
    let without_order = Approval {
        removal: None,
        ..approval.clone()
    };
    assert!(rig.host.approved(&id, without_order).await.is_err());
    rig.host.approved(&id, approval).await.unwrap();
    assert!(matches!(
        rig.host.record_proceed(&session.link, in_time()).await,
        Err(HostError::WrongStep(SetupState::Approved))
    ));
    assert!(matches!(
        rig.host.ticket(&session.link).await,
        Err(HostError::WrongStep(SetupState::Approved))
    ));
    rig.host.join_accepted(&session.link).await.unwrap();
    *rig.grants.refuse.lock().unwrap() = Some(GrantRefused::RemovalRefused("busy".into()));
    assert!(matches!(
        rig.host.ticket(&session.link).await,
        Err(HostError::Grant(GrantRefused::RemovalRefused(_)))
    ));
    *rig.grants.refuse.lock().unwrap() = None;
    rig.host.ticket(&session.link).await.unwrap();
    let issued = rig.grants.issued.lock().unwrap().clone();
    assert_eq!(issued[0].act, act);
    assert_eq!(issued[0].removal, Some(removal()));
}

#[tokio::test]
async fn a_cancel_never_succeeds_beside_a_grant_in_progress() {
    for refused in [false, true] {
        let rig = Rig::new().await;
        let (id, _endpoint, session) = rig.ready().await;
        let act = rig.join(&id, None).await;
        rig.approve(&id, &act).await;
        if refused {
            *rig.grants.refuse.lock().unwrap() = Some(GrantRefused::RemovalRefused("busy".into()));
        }
        let (hold, reached, go_on) = pause();
        *rig.grants.hold.lock().unwrap() = Some(hold);
        let (ticket, ()) = tokio::join!(rig.host.ticket(&session.link), async {
            reached.await.unwrap();
            assert!(matches!(
                rig.host.cancel(&id).await,
                Err(HostError::TooLate)
            ));
            assert!(matches!(
                rig.host.ticket(&session.link).await,
                Err(HostError::Busy)
            ));
            go_on.send(()).unwrap();
        });
        assert_eq!(ticket.is_err(), refused);
        assert_eq!(rig.grants.issued.lock().unwrap().is_empty(), refused);
        assert_eq!(rig.host.cancel(&id).await.is_ok(), refused);
    }
}

#[tokio::test]
async fn a_reader_paused_between_its_two_reads_leaves_a_changed_setup_open() {
    let rig = Rig::new().await;
    let (id, _endpoint, _session) = rig.ready().await;
    let act = rig.join(&id, None).await;
    let approval = rig.ceremony(&act, true).await;
    let (hold, reached, go_on) = pause();
    *rig.host.inner.between_reads.lock().unwrap() = Some(hold);
    let (seen, ()) = tokio::join!(rig.host.status(&id), async {
        reached.await.unwrap();
        rig.host.approved(&id, approval).await.unwrap();
        go_on.send(()).unwrap();
    });
    let seen = seen.unwrap();
    assert_eq!(seen.state, SetupState::Approved);
    assert_eq!(seen.closed_reason, None);
    let current = rig.host.current(&id).await.unwrap();
    assert_eq!(current.state, SetupState::Approved);
}

#[tokio::test]
async fn a_database_one_revision_behind_never_makes_an_unspent_approval_count() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.ready().await;
    let act = rig.install(&id).await;
    let before = rig.row(&id).await;
    let approval = rig.ceremony(&act, true).await;
    let ceremony = approval.ceremony_id.clone();
    rig.host.approved(&id, approval).await.unwrap();

    let db = rig.db().await;
    db.execute("DELETE FROM box_setups", ()).await.unwrap();
    box_setups::insert(&db, &before).await.unwrap();
    let caught_up = rig.host.current(&id).await.unwrap();
    assert_eq!(caught_up.revision, before.revision + 1);
    assert_eq!(rig.host.current(&id).await.unwrap(), caught_up);

    db.execute(
        "DELETE FROM security_key_ceremonies WHERE id=?1",
        (ceremony,),
    )
    .await
    .unwrap();
    assert!(matches!(
        rig.host.record_proceed(&session.link, in_time()).await,
        Err(HostError::ApprovalMismatch)
    ));
    let closed = rig.row(&id).await.closed_reason;
    assert_eq!(closed, Some(ClosedReason::ApprovalMismatch));
    assert!(rig.host.ticket(&session.link).await.is_err());
}

#[tokio::test]
async fn an_older_database_closes_the_setup() {
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let id = &seed.setup_id;
    let old = rig.row(id).await;
    let endpoint = rig.boot_box(id, *seed.token.as_bytes());
    rig.pair(id, &endpoint).await.unwrap();
    rig.host.ask_for_stick_removal(id).await.unwrap();
    let db = rig.db().await;
    db.execute("DELETE FROM box_setups", ()).await.unwrap();
    box_setups::insert(&db, &old).await.unwrap();
    assert!(matches!(
        rig.host.current(id).await,
        Err(HostError::NotOpen(Some(ClosedReason::RecordMismatch)))
    ));
}

#[tokio::test]
async fn stick_removal_counts_once_and_only_when_asked() {
    for (asked, wait, repeat) in [(false, 0, false), (true, 60_001, false), (true, 0, true)] {
        let rig = Rig::new().await;
        let (id, _endpoint, session) = rig.paired().await;
        if asked {
            rig.host.ask_for_stick_removal(&id).await.unwrap();
            rig.advance(wait);
        }
        if repeat {
            rig.host
                .stick_removal_reported(&session.link)
                .await
                .unwrap();
        }
        assert!(matches!(
            rig.host.stick_removal_reported(&session.link).await,
            Err(HostError::NotOpen(Some(ClosedReason::RemovalMismatch)))
        ));
    }
}

#[tokio::test]
async fn a_repeated_removal_report_stops_an_approved_setup() {
    for install in [true, false] {
        let rig = Rig::new().await;
        let (id, _endpoint, session) = rig.ready().await;
        let act = if install {
            rig.install(&id).await
        } else {
            rig.join(&id, None).await
        };
        rig.approve(&id, &act).await;
        assert!(matches!(
            rig.host.stick_removal_reported(&session.link).await,
            Err(HostError::NotOpen(Some(ClosedReason::RemovalMismatch)))
        ));
        let next = if install {
            rig.host.record_proceed(&session.link, in_time()).await
        } else {
            rig.host.ticket(&session.link).await.map(drop)
        };
        assert!(matches!(
            next,
            Err(HostError::NotOpen(Some(ClosedReason::RemovalMismatch)))
        ));
        assert!(rig.grants.issued.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn activity_recorded_while_an_idle_close_is_decided_keeps_the_setup_open() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.ready().await;
    let act = rig.install(&id).await;
    rig.approve(&id, &act).await;
    rig.host
        .record_proceed(&session.link, in_time())
        .await
        .unwrap();
    rig.advance(2 * HOUR - 1);
    let (hold, reached, go_on) = pause();
    *rig.host.inner.between_reads.lock().unwrap() = Some(hold);
    let (seen, ()) = tokio::join!(rig.host.status(&id), async {
        reached.await.unwrap();
        rig.host.record_activity(&session.link).await.unwrap();
        rig.advance(1);
        go_on.send(()).unwrap();
    });
    assert_eq!(seen.unwrap().state, SetupState::Proceeding);
    rig.advance(2 * HOUR - 2);
    rig.host.install_reported(&session.link).await.unwrap();
    rig.host.ticket(&session.link).await.unwrap();
    rig.advance(2 * HOUR);
    assert!(matches!(
        rig.host.record_activity(&session.link).await,
        Err(HostError::NotOpen(Some(ClosedReason::Idle)))
    ));
}

#[tokio::test]
async fn two_setups_at_once_keep_their_own_boxes() {
    let rig = Rig::new().await;
    let (a, b) = (rig.stick().await, rig.stick().await);
    let box_a = rig.boot_box(&a.setup_id, *a.token.as_bytes());
    let box_b = rig.boot_box(&b.setup_id, *b.token.as_bytes());
    let (first, second) =
        tokio::join!(rig.pair(&a.setup_id, &box_a), rig.pair(&b.setup_id, &box_b));
    let pin_a = rig.row(&a.setup_id).await.box_pin;
    let pin_b = rig.row(&b.setup_id).await.box_pin;
    assert_eq!(Some(first.unwrap().paired.pin().peer), pin_a);
    assert_eq!(Some(second.unwrap().paired.pin().peer), pin_b);
    assert_ne!(pin_a, pin_b);
}

#[tokio::test]
async fn a_relay_between_the_host_and_the_box_carries_only_ciphertext() {
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let id = &seed.setup_id;
    let endpoint = rig.boot_box(id, *seed.token.as_bytes());
    let (left, relay_left) = duplex(4096);
    let (relay_right, right) = duplex(4096);
    let carried = Mutex::new(Vec::new());
    let copy = |mut from: tokio::io::ReadHalf<DuplexStream>,
                mut to: tokio::io::WriteHalf<DuplexStream>| {
        let carried = &carried;
        async move {
            let mut buffer = [0; 4096];
            loop {
                match from.read(&mut buffer).await {
                    Ok(read) if read > 0 => {
                        carried.lock().unwrap().extend_from_slice(&buffer[..read]);
                        if to.write_all(&buffer[..read]).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        }
    };
    let (a_read, a_write) = tokio::io::split(relay_left);
    let (b_read, b_write) = tokio::io::split(relay_right);
    let sentinel = b"hardware summary sentinel";
    let exchange = async {
        let (session, accepted) = tokio::join!(
            rig.host.pair(id, left, &rig.orchestrator),
            endpoint.accept(right)
        );
        let mut session = session.unwrap();
        let mut accepted = accepted.unwrap();
        assert_eq!(accepted.pin().peer, rig.orchestrator.fingerprint());
        accepted.write_all(sentinel).await.unwrap();
        accepted.flush().await.unwrap();
        let mut received = vec![0; sentinel.len()];
        session.paired.read_exact(&mut received).await.unwrap();
        assert_eq!(received, sentinel);
    };
    tokio::select! {
        () = exchange => {}
        _ = async { tokio::join!(copy(a_read, b_write), copy(b_read, a_write)) } => {
            panic!("the exchange outlives the relay")
        }
    }
    let carried = carried.into_inner().unwrap();
    assert!(carried.len() > 1000);
    for clear in [
        seed.token.as_bytes().as_slice(),
        id.as_bytes(),
        sentinel.as_slice(),
    ] {
        assert!(!carried.windows(clear.len()).any(|window| window == clear));
    }
}

fn details_message(id: &str) -> wire::ToBox {
    wire::ToBox::Details {
        installation_id: "installation-1".into(),
        setup_id: id.into(),
        approval_keys: Vec::new(),
        endpoints: Vec::new(),
    }
}

fn approval_message(act: SetupAct) -> wire::ToBox {
    wire::ToBox::Approval(Box::new(wire::SignedAct {
        act,
        ceremony_id: "ceremony".into(),
        installation_id: "installation-1".into(),
        nonce: [0; 32],
        issued_at_ms: 1,
        expires_at_ms: 2,
        shown: None,
        signature: wire::Signature::Mac(cairn_common::mac_key::Assertion {
            ceremony_id: "ceremony".into(),
            key_id: "key".into(),
            signatures: cairn_common::mac_key::Signatures {
                p256: Vec::new(),
                mldsa65: Vec::new(),
            },
        }),
    }))
}

fn ticket_message() -> wire::ToBox {
    wire::ToBox::Ticket {
        executor_id: "exec-new".into(),
        grant: wire::SecretText::new("grant".into()),
        endpoints: Vec::new(),
        orchestrator_pins: Vec::new(),
    }
}

#[tokio::test]
async fn a_clock_set_back_during_a_reconnection_does_not_revive_an_old_approval() {
    let rig = Rig::new().await;
    let (id, endpoint, _) = rig.ready().await;
    let act = rig.join(&id, None).await;
    let old = rig.ceremony(&act, true).await;
    rig.advance(1000);
    let (hold, reached, go_on) = pause();
    *rig.host.inner.between_reads.lock().unwrap() = Some(hold);
    let (resumed, ()) = tokio::join!(rig.resume(&id, &endpoint), async {
        reached.await.unwrap();
        rig.advance(-1000);
        go_on.send(()).unwrap();
    });
    let link = resumed.unwrap().link;
    let mismatch = |result: Result<(), HostError>| {
        assert!(matches!(result, Err(HostError::ApprovalMismatch)));
    };
    mismatch(rig.host.approved(&id, old.clone()).await);

    rig.host
        .challenged(&link, ChallengeFor::Join, [200; 32])
        .await
        .unwrap();
    mismatch(rig.host.approved(&id, old).await);
    let naming = |challenge| {
        let mut act = act.clone();
        if let SetupAct::Join { target, .. } = &mut act {
            target.box_challenge = challenge;
        }
        act
    };
    let never_sent = rig.ceremony(&naming([201; 32]), true).await;
    mismatch(rig.host.approved(&id, never_sent).await);
    let fresh = rig.ceremony(&naming([200; 32]), true).await;
    rig.host
        .challenged(&link, ChallengeFor::Install, [200; 32])
        .await
        .unwrap();
    mismatch(rig.host.approved(&id, fresh.clone()).await);
    rig.host
        .challenged(&link, ChallengeFor::Join, [200; 32])
        .await
        .unwrap();
    rig.host.approved(&id, fresh).await.unwrap();
    assert!(matches!(
        rig.host
            .challenged(&link, ChallengeFor::Join, [202; 32])
            .await,
        Err(HostError::WrongStep(SetupState::Approved))
    ));
}

#[tokio::test]
async fn a_saved_change_the_row_can_never_hold_closes_the_setup() {
    let rig = Rig::new().await;
    let (id, _endpoint, _) = rig.ready().await;
    let mut next = rig.row(&id).await;
    let expected = next.revision;
    next.revision += 1;
    next.executor_id = Some("x".repeat(201));
    let change = serde_json::to_string(&next).unwrap();
    let setup = id.clone();
    rig.host
        .custody(move |tx| tx.advance(&setup, expected, change, |_| Ok(())))
        .await
        .unwrap();
    assert!(matches!(
        rig.host.cancel(&id).await,
        Err(HostError::NotOpen(Some(ClosedReason::ChangeRefused)))
    ));
    let status = rig.host.status(&id).await.unwrap();
    assert_eq!(status.closed_reason, Some(ClosedReason::ChangeRefused));
}

#[tokio::test]
async fn setting_the_clock_back_does_not_lengthen_the_wait_for_stick_removal() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.paired().await;
    rig.host.ask_for_stick_removal(&id).await.unwrap();
    rig.advance(50_000);
    rig.advance(-40_000);
    rig.advance(30_000);
    assert!(matches!(
        rig.host.stick_removal_reported(&session.link).await,
        Err(HostError::NotOpen(Some(ClosedReason::RemovalMismatch)))
    ));
}

#[tokio::test]
async fn a_host_stopped_between_the_two_writes_of_a_step_finishes_that_step() {
    for (step, left) in [
        ("approve", SetupState::Approved),
        ("proceed", SetupState::Proceeding),
        ("ticket", SetupState::Ticketed),
        ("cancel", SetupState::Closed),
    ] {
        let mut rig = Rig::new().await;
        let (id, _endpoint, session) = rig.ready().await;
        let act = if step == "ticket" {
            rig.join(&id, None).await
        } else {
            rig.install(&id).await
        };
        let approval = rig.ceremony(&act, true).await;
        if step != "approve" {
            rig.approve(&id, &act).await;
        }
        let before = rig.row(&id).await;
        let (hold, reached, go_on) = pause();
        *rig.host.inner.between_writes.lock().unwrap() = Some(hold);
        let (stopped, link, setup) = (rig.host.clone(), session.link.clone(), id.clone());
        let running = async move {
            let _ = match step {
                "approve" => stopped.approved(&setup, approval).await,
                "proceed" => stopped.record_proceed(&link, in_time()).await,
                "ticket" => stopped.ticket(&link).await.map(drop),
                _ => stopped.cancel(&setup).await,
            };
        };
        tokio::join!(running, async {
            reached.await.unwrap();
            assert_eq!(rig.row(&id).await, before, "{step}");
            rig.restart().await;
            match rig.host.current(&id).await {
                Ok(row) => assert_eq!(row.state, left, "{step}"),
                Err(HostError::NotOpen(Some(ClosedReason::Cancelled))) => {
                    assert_eq!(step, "cancel");
                }
                Err(error) => panic!("{step}: {error}"),
            }
            drop(go_on);
        });
        assert_eq!(rig.row(&id).await.state, left, "{step}");
    }
}

#[tokio::test]
async fn a_database_that_fails_for_a_while_loses_no_change() {
    let rig = Rig::new().await;
    let (id, _endpoint, _) = rig.ready().await;
    let act = rig.install(&id).await;
    let approval = rig.ceremony(&act, true).await;
    let db = rig.db().await;
    let (hold, reached, go_on) = pause();
    *rig.host.inner.between_writes.lock().unwrap() = Some(hold);
    let (approved, ()) = tokio::join!(rig.host.approved(&id, approval), async {
        reached.await.unwrap();
        db.execute("ALTER TABLE box_setups RENAME TO box_setups_away", ())
            .await
            .unwrap();
        go_on.send(()).unwrap();
    });
    assert!(matches!(approved, Err(HostError::Record(_))));
    assert!(matches!(
        rig.host.cancel(&id).await,
        Err(HostError::Record(_))
    ));
    db.execute("ALTER TABLE box_setups_away RENAME TO box_setups", ())
        .await
        .unwrap();
    let row = rig.host.current(&id).await.unwrap();
    assert_eq!(row.state, SetupState::Approved);
    rig.host.cancel(&id).await.unwrap();
}

#[tokio::test]
async fn an_old_database_and_a_copied_sealed_file_put_back_together_pair_nothing() {
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let id = &seed.setup_id;
    let old = rig.row(id).await;
    let sealed = rig.home.join("box-setup.sealed");
    let saved = rig.home.join("saved");
    std::fs::copy(&sealed, &saved).unwrap();
    rig.host.cancel(id).await.unwrap();

    let db = rig.db().await;
    db.execute("DELETE FROM box_setups", ()).await.unwrap();
    box_setups::insert(&db, &old).await.unwrap();
    std::fs::rename(&saved, &sealed).unwrap();
    let endpoint = rig.boot_box(id, *seed.token.as_bytes());
    assert!(matches!(
        rig.pair(id, &endpoint).await,
        Err(HostError::NotOpen(Some(ClosedReason::CustodyLost)))
    ));
}

#[tokio::test]
async fn two_boxes_racing_for_one_stick_end_with_one_pin() {
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let id = &seed.setup_id;
    let token = *seed.token.as_bytes();
    let (box_a, box_b) = (rig.boot_box(id, token), rig.boot_box(id, token));
    let second_host = host(&rig.home, &rig.key, &rig.machine, rig.grants.clone()).await;
    let ((left_a, right_a), (left_b, right_b)) = (duplex(4096), duplex(4096));
    let (a, b, _, _) = tokio::join!(
        rig.host.pair(id, left_a, &rig.orchestrator),
        second_host.pair(id, left_b, &rig.orchestrator),
        box_a.accept(right_a),
        box_b.accept(right_b)
    );
    let (won, lost) = match (a, b) {
        (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => (won, lost),
        _ => panic!("exactly one box pairs"),
    };
    assert!(matches!(lost, HostError::StickUsed), "{lost}");
    let row = rig.host.current(id).await.unwrap();
    assert_eq!(row.box_pin, Some(won.paired.pin().peer));
    assert!(row.other_box_tried);
}

#[tokio::test]
async fn a_second_box_after_ticketing_is_reported_and_the_approved_box_still_gets_its_ticket() {
    for refusal in [
        GrantRefused::Unavailable("stopped".into()),
        GrantRefused::RemovalRefused("busy".into()),
    ] {
        let rig = Rig::new().await;
        let seed = rig.stick().await;
        let id = &seed.setup_id;
        let token = *seed.token.as_bytes();
        let endpoint = rig.boot_box(id, token);
        let session = rig.pair(id, &endpoint).await.unwrap();
        rig.host.ask_for_stick_removal(id).await.unwrap();
        rig.host
            .stick_removal_reported(&session.link)
            .await
            .unwrap();
        let act = rig.join(id, None).await;
        rig.approve(id, &act).await;
        *rig.grants.refuse.lock().unwrap() = Some(refusal.clone());
        assert!(rig.host.ticket(&session.link).await.is_err());
        *rig.grants.refuse.lock().unwrap() = None;
        assert_eq!(rig.host.status(id).await.unwrap().warning(), None);
        assert!(matches!(
            rig.pair(id, &rig.boot_box(id, token)).await,
            Err(HostError::StickUsed)
        ));
        let warning = rig.host.status(id).await.unwrap().warning().unwrap();
        let session = rig.resume(id, &endpoint).await.unwrap();
        let ticket = rig.host.ticket(&session.link).await;
        if matches!(refusal, GrantRefused::RemovalRefused(_)) {
            assert!(warning.contains("new stick"));
            assert!(matches!(ticket, Err(HostError::OtherBoxTried)));
            continue;
        }
        ticket.unwrap();
        rig.host.joined(id).await.unwrap();
        let status = rig.host.status(id).await.unwrap();
        assert_eq!(status.state, SetupState::Joined);
        assert_eq!(status.warning(), Some(warning));
        assert!(warning.contains("remove it"));
    }
}

#[tokio::test]
async fn an_accepted_join_survives_a_reconnection_and_a_lost_acceptance_does_not() {
    for accepted in [true, false] {
        let rig = Rig::new().await;
        let (id, endpoint, _) = rig.ready().await;
        let act = rig.join(&id, None).await;
        if accepted {
            rig.approve(&id, &act).await;
        } else {
            let approval = rig.ceremony(&act, true).await;
            rig.host.approved(&id, approval).await.unwrap();
        }
        let mut session = rig.resume(&id, &endpoint).await.unwrap();
        let mut on_box = wire::Sequence::resumed_after_join_approval();
        let ticket = rig.host.ticket(&session.link).await;
        let message = if accepted {
            ticket.unwrap();
            ticket_message()
        } else {
            assert!(matches!(
                ticket,
                Err(HostError::WrongStep(SetupState::Paired))
            ));
            details_message(&id)
        };
        session.sequence.to_box(&message).unwrap();
        on_box.to_box(&message).unwrap();
    }
}

#[tokio::test]
async fn a_change_the_row_cannot_hold_is_refused_and_the_setup_can_still_be_cancelled() {
    let rig = Rig::new().await;
    let (id, _endpoint, _) = rig.ready().await;
    let act = rig.join(&id, Some("exec-old")).await;
    let before = rig.row(&id).await;
    let approval = Approval {
        removal: Some(RemovalOrder {
            provenance: "x".repeat(8193),
            ..removal()
        }),
        ..rig.ceremony(&act, true).await
    };
    assert!(rig.host.approved(&id, approval).await.is_err());
    assert_eq!(rig.host.current(&id).await.unwrap(), before);
    rig.host.cancel(&id).await.unwrap();
}

#[tokio::test]
async fn the_idle_limit_holds_when_the_clock_goes_back_unseen() {
    let rig = Rig::new().await;
    let (id, _endpoint, _) = rig.ready().await;
    rig.advance(2 * HOUR);
    rig.advance(10 - 2 * HOUR);
    assert!(matches!(
        rig.host.current(&id).await,
        Err(HostError::NotOpen(Some(ClosedReason::Idle)))
    ));
}

#[tokio::test]
async fn both_ends_accept_stick_removal_after_approval_and_the_setup_closes() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.ready().await;
    let act = rig.join(&id, None).await;
    let mut sequence = wire::Sequence::paired();
    sequence.to_box(&details_message(&id)).unwrap();
    let reported = |text: &str| wire::Reported::new(text).unwrap();
    sequence
        .from_box(&wire::FromBox::JoinSummary {
            installed: wire::Installed {
                image_version: reported("2027.1.0"),
                image_digest: [8; 32],
                system_disk: reported("disk-a"),
                route_tested: true,
            },
            challenge: [7; 32],
        })
        .unwrap();
    rig.approve(&id, &act).await;
    sequence.to_box(&approval_message(act)).unwrap();
    sequence.from_box(&wire::FromBox::StickRemoved {}).unwrap();
    assert!(matches!(
        rig.host.stick_removal_reported(&session.link).await,
        Err(HostError::NotOpen(Some(ClosedReason::RemovalMismatch)))
    ));
}

#[tokio::test]
async fn a_stick_removed_while_the_box_waits_for_proceed_closes_the_setup_once_the_box_returns() {
    for proceed_recorded in [false, true] {
        let rig = Rig::new().await;
        let (id, endpoint, first) = rig.ready().await;
        let act = rig.install(&id).await;
        rig.approve(&id, &act).await;
        if proceed_recorded {
            rig.host
                .record_proceed(&first.link, in_time())
                .await
                .unwrap();
        }
        let mut session = rig.resume(&id, &endpoint).await.unwrap();
        assert!(matches!(
            rig.host.record_proceed(&first.link, in_time()).await,
            Err(HostError::ConnectionReplaced)
        ));
        let removed = wire::FromBox::StickRemoved {};
        if proceed_recorded {
            assert!(matches!(
                rig.host.cancel(&id).await,
                Err(HostError::TooLate)
            ));
        }
        let mut on_box = wire::Sequence::paired();
        for sequence in [&mut on_box, &mut session.sequence] {
            sequence.from_box(&wire::FromBox::NothingErased {}).unwrap();
            sequence.from_box(&removed).unwrap();
        }
        rig.host.nothing_erased(&session.link).await.unwrap();
        let reason = ClosedReason::RemovalMismatch;
        closed_by(rig.host.stick_removal_reported(&session.link).await, reason);
        assert!(matches!(
            rig.host.record_proceed(&session.link, in_time()).await,
            Err(HostError::NotOpen(Some(found))) if found == reason
        ));
        assert!(rig.grants.issued.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_completed_install_that_lost_its_ticket_resumes_and_receives_it() {
    let rig = Rig::new().await;
    let (id, endpoint, first) = rig.ready().await;
    let act = rig.install(&id).await;
    rig.approve(&id, &act).await;
    rig.host
        .record_proceed(&first.link, in_time())
        .await
        .unwrap();
    rig.host.install_reported(&first.link).await.unwrap();
    for state in [SetupState::Installed, SetupState::Ticketed] {
        assert_eq!(rig.row(&id).await.state, state);
        let mut session = rig.resume(&id, &endpoint).await.unwrap();
        let mut on_box = wire::Sequence::resumed_after_proceed();
        let complete = wire::FromBox::InstallComplete {};
        on_box.from_box(&complete).unwrap();
        session.sequence.from_box(&complete).unwrap();
        rig.host.install_reported(&session.link).await.unwrap();
        assert_eq!(rig.row(&id).await.state, state);
        assert!(rig
            .host
            .record_proceed(&session.link, in_time())
            .await
            .is_err());
        rig.host.ticket(&session.link).await.unwrap();
        session.sequence.to_box(&ticket_message()).unwrap();
        on_box.to_box(&ticket_message()).unwrap();
    }
}

#[tokio::test]
async fn a_join_that_lost_its_ticket_resumes_and_receives_it() {
    let rig = Rig::new().await;
    let (id, endpoint, first) = rig.ready().await;
    let act = rig.join(&id, None).await;
    rig.approve(&id, &act).await;
    rig.host.ticket(&first.link).await.unwrap();
    let mut session = rig.resume(&id, &endpoint).await.unwrap();
    assert!(rig.host.install_reported(&session.link).await.is_err());
    rig.host.ticket(&session.link).await.unwrap();
    let mut on_box = wire::Sequence::resumed_after_join_approval();
    for sequence in [&mut session.sequence, &mut on_box] {
        sequence.to_box(&ticket_message()).unwrap();
    }
}

fn closed_by<T>(result: Result<T, HostError>, reason: ClosedReason) {
    match result {
        Err(HostError::NotOpen(Some(found))) => assert_eq!(found, reason),
        Err(error) => panic!("{error}"),
        Ok(_) => panic!("the setup is still open"),
    }
}

#[tokio::test]
async fn a_host_restart_ends_a_paired_setup_however_recent_the_clock_makes_it_look() {
    let mut rig = Rig::new().await;
    let (id, endpoint, _) = rig.ready().await;
    let last_active = rig.machine.now_ms();
    rig.advance(10 * HOUR);
    rig.reboot();
    rig.machine.now.store(last_active, Ordering::SeqCst);
    rig.advance(1000);
    rig.restart().await;
    closed_by(
        rig.resume(&id, &endpoint).await,
        ClosedReason::HostRestarted,
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Restarted {
    Nothing,
    Cairn,
    Host,
}

#[tokio::test]
async fn a_cancelled_setup_put_back_whole_stays_closed_once_the_host_restarts() {
    for restarted in [Restarted::Nothing, Restarted::Cairn, Restarted::Host] {
        let mut rig = Rig::new().await;
        let (id, endpoint, _) = rig.ready().await;
        let act = rig.join(&id, None).await;
        rig.approve(&id, &act).await;
        let sealed = rig.home.join("box-setup.sealed");
        let saved = rig.home.join("saved");
        std::fs::hard_link(&sealed, &saved).unwrap();
        let old = rig.row(&id).await;
        rig.host.cancel(&id).await.unwrap();

        let db = rig.db().await;
        db.execute("DELETE FROM box_setups", ()).await.unwrap();
        box_setups::insert(&db, &old).await.unwrap();
        std::fs::rename(&saved, &sealed).unwrap();
        if restarted == Restarted::Host {
            rig.reboot();
        }
        if restarted != Restarted::Nothing {
            rig.restart().await;
        }
        let resumed = rig.resume(&id, &endpoint).await;
        if restarted == Restarted::Host {
            closed_by(resumed, ClosedReason::HostRestarted);
            assert!(rig.grants.issued.lock().unwrap().is_empty());
        } else {
            assert!(resumed.is_ok(), "a known limit: {restarted:?}");
        }
    }
}

#[tokio::test]
async fn a_host_restart_ends_a_setup_at_every_step_and_a_new_stick_starts_again() {
    for state in [
        SetupState::Paired,
        SetupState::Approved,
        SetupState::Proceeding,
        SetupState::Installed,
        SetupState::Ticketed,
    ] {
        let mut rig = Rig::new().await;
        let (id, endpoint, session) = rig.ready().await;
        let link = &session.link;
        if state != SetupState::Paired {
            let act = rig.install(&id).await;
            rig.approve(&id, &act).await;
        }
        if !matches!(state, SetupState::Paired | SetupState::Approved) {
            rig.host.record_proceed(link, in_time()).await.unwrap();
        }
        if matches!(state, SetupState::Installed | SetupState::Ticketed) {
            rig.host.install_reported(link).await.unwrap();
        }
        if state == SetupState::Ticketed {
            rig.host.ticket(link).await.unwrap();
        }
        assert_eq!(rig.row(&id).await.state, state);
        let issued = rig.grants.issued.lock().unwrap().len();

        rig.reboot();
        rig.restart().await;
        closed_by(
            rig.resume(&id, &endpoint).await,
            ClosedReason::HostRestarted,
        );
        closed_by(rig.host.ticket(link).await, ClosedReason::HostRestarted);
        assert_eq!(rig.grants.issued.lock().unwrap().len(), issued);
        let status = rig.host.status(&id).await.unwrap();
        assert_eq!(status.closed_from, Some(state));
        let said = status.after_restart().unwrap();
        let untouched = matches!(state, SetupState::Paired | SetupState::Approved);
        assert_eq!(said.contains("Nothing was erased"), untouched, "{said}");
        assert!(said.contains("ake a new stick"), "{said}");
        rig.ready().await;
    }
}

#[tokio::test]
async fn a_resume_whose_handshake_crosses_the_idle_limit_is_refused() {
    let rig = Rig::new().await;
    let (id, endpoint, _) = rig.ready().await;
    rig.advance(2 * HOUR - 1);
    let (left, mut relay_left) = duplex(4096);
    let (mut relay_right, right) = duplex(4096);
    let relay = async {
        let mut hello = vec![0; 4096];
        let read = relay_left.read(&mut hello).await.unwrap();
        rig.advance(1);
        relay_right.write_all(&hello[..read]).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut relay_left, &mut relay_right).await;
    };
    let exchange = async {
        tokio::join!(
            rig.host.resume(&id, left, &rig.orchestrator),
            endpoint.accept(right)
        )
        .0
    };
    tokio::pin!(relay);
    tokio::pin!(exchange);
    let resumed = tokio::select! {
        resumed = &mut exchange => resumed,
        () = &mut relay => exchange.await,
    };
    closed_by(resumed, ClosedReason::Idle);
}

#[tokio::test]
async fn a_removal_report_after_a_recorded_ticket_still_ends_in_that_ticket() {
    let rig = Rig::new().await;
    let (id, endpoint, first) = rig.ready().await;
    let act = rig.join(&id, None).await;
    rig.approve(&id, &act).await;
    rig.host.ticket(&first.link).await.unwrap();
    let mut session = rig.resume(&id, &endpoint).await.unwrap();
    let mut on_box = wire::Sequence::resumed_after_join_approval();
    for sequence in [&mut on_box, &mut session.sequence] {
        sequence.from_box(&wire::FromBox::StickRemoved {}).unwrap();
    }
    rig.host
        .stick_removal_reported(&session.link)
        .await
        .unwrap();
    rig.host.ticket(&session.link).await.unwrap();
    for sequence in [&mut session.sequence, &mut on_box] {
        sequence.to_box(&ticket_message()).unwrap();
    }
    rig.host.joined(&id).await.unwrap();
}

#[tokio::test]
async fn a_paired_setup_ends_a_day_after_pairing_however_busy_it_is() {
    for clock_set_back in [false, true] {
        let rig = Rig::new().await;
        let seed = rig.stick().await;
        let id = &seed.setup_id;
        rig.advance(23 * HOUR);
        let endpoint = rig.boot_box(id, *seed.token.as_bytes());
        let session = rig.pair(id, &endpoint).await.unwrap();
        let expires = rig.machine.now_ms() + 24 * HOUR;
        assert_eq!(rig.host.status(id).await.unwrap().expires_at_ms, expires);
        for _ in 0..23 {
            rig.advance(HOUR);
            rig.host.record_activity(&session.link).await.unwrap();
        }
        rig.advance(HOUR);
        if clock_set_back {
            rig.advance(1 - HOUR);
        }
        closed_by(
            rig.host.record_activity(&session.link).await,
            ClosedReason::Expired,
        );
    }
}

#[tokio::test]
async fn a_stick_needs_an_approval_key_and_names_every_usable_one() {
    let rig = Rig::new().await;
    let db = rig.db().await;
    enroll(&db, 2).await;
    let seed = rig.stick().await;
    assert_eq!(
        seed.approval_keys_digest,
        approval_keys_digest(&seed.installation_id, &[approval_key(2), approval_key(1)]).unwrap()
    );
    revoke_keys(&db).await;
    let refused = rig
        .host
        .make_stick(vec![rig.orchestrator.fingerprint()])
        .await;
    assert!(matches!(refused, Err(HostError::NoApprovalKey)));
}

#[tokio::test]
async fn a_key_added_or_removed_after_the_stick_was_made_needs_a_new_stick() {
    for added in [true, false] {
        let rig = Rig::new().await;
        let (id, _endpoint, session) = rig.ready().await;
        let details = rig.host.details(&session.link, Vec::new()).await.unwrap();
        assert!(matches!(
            details,
            wire::ToBox::Details { approval_keys, setup_id, installation_id, .. }
                if approval_keys == [approval_key(1)]
                    && setup_id == id
                    && installation_id == "installation-1"
        ));
        let (approved, _other, other_session) = rig.ready().await;
        let act = rig.install(&approved).await;
        rig.approve(&approved, &act).await;
        let act = rig.install(&id).await;
        let approval = rig.ceremony(&act, true).await;
        assert!(!rig.host.status(&id).await.unwrap().approval_keys_changed);

        let db = rig.db().await;
        if added {
            enroll(&db, 2).await;
        } else {
            revoke_keys(&db).await;
        }
        assert!(rig.host.status(&id).await.unwrap().approval_keys_changed);
        let refused = [
            rig.host.details(&session.link, Vec::new()).await.map(drop),
            rig.host.approved(&id, approval).await,
            rig.host
                .record_proceed(&other_session.link, in_time())
                .await,
        ];
        for refused in refused {
            assert!(matches!(refused, Err(HostError::ApprovalKeysChanged)));
        }
        rig.host.cancel(&id).await.unwrap();
    }
}

#[tokio::test]
async fn a_proceed_saved_after_the_box_gave_up_is_undone_when_the_box_returns() {
    let rig = Rig::new().await;
    let (id, endpoint, first) = rig.ready().await;
    let act = rig.install(&id).await;
    let old = rig.ceremony(&act, true).await;
    rig.host.approved(&id, old.clone()).await.unwrap();
    let (hold, reached, go_on) = pause();
    *rig.host.inner.between_writes.lock().unwrap() = Some(hold);
    let answer_by = AnswerBy::within(Duration::from_millis(500));
    let (recorded, ()) = tokio::join!(rig.host.record_proceed(&first.link, answer_by), async {
        reached.await.unwrap();
        while !answer_by.passed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        go_on.send(()).unwrap();
    });
    recorded.unwrap();
    assert_eq!(rig.row(&id).await.state, SetupState::Proceeding);

    let (left, right) = duplex(4096);
    let (session, on_box) = tokio::join!(
        rig.host.resume(&id, left, &rig.orchestrator),
        endpoint.accept(right)
    );
    let (mut session, mut on_box) = (session.unwrap(), on_box.unwrap());
    assert!(matches!(
        rig.host.nothing_erased(&first.link).await,
        Err(HostError::ConnectionReplaced)
    ));
    wire::send(&mut on_box, &wire::FromBox::NothingErased {})
        .await
        .unwrap();
    assert!(matches!(
        session.receive().await.unwrap(),
        wire::FromBox::NothingErased {}
    ));
    for _ in 0..2 {
        rig.host.nothing_erased(session.link()).await.unwrap();
    }
    let row = rig.row(&id).await;
    assert_eq!((row.state, row.ceremony_id), (SetupState::Paired, None));
    let details = rig.host.details(session.link(), Vec::new()).await.unwrap();
    session.send(&details).await.unwrap();

    assert!(matches!(
        rig.host.approved(&id, old).await,
        Err(HostError::ApprovalMismatch)
    ));
    let act = rig.install(&id).await;
    rig.approve(&id, &act).await;
    rig.host
        .record_proceed(session.link(), in_time())
        .await
        .unwrap();
    rig.host.install_reported(session.link()).await.unwrap();
    assert!(matches!(
        rig.host.nothing_erased(session.link()).await,
        Err(HostError::WrongStep(SetupState::Installed))
    ));
    rig.host.ticket(session.link()).await.unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Proceed {
    Recorded,
    Refused,
}

#[tokio::test]
async fn a_box_hears_proceed_only_after_its_own_setup_has_recorded_it() {
    const READY: u8 = 0x51;
    const PROCEED: u8 = 0x52;
    let reported = |text: &str| wire::Reported::new(text).unwrap();
    for case in [Proceed::Recorded, Proceed::Refused] {
        let rig = Rig::new().await;
        let (id, endpoint, _) = rig.ready().await;
        let (left, right) = duplex(4096);
        let (session, on_box) = tokio::join!(
            rig.host.resume(&id, left, &rig.orchestrator),
            endpoint.accept(right)
        );
        let (mut session, mut on_box) = (session.unwrap(), on_box.unwrap());
        let act = rig.install(&id).await;
        rig.approve(&id, &act).await;
        let sequence = &mut session.sequence;
        sequence.to_box(&details_message(&id)).unwrap();
        sequence
            .from_box(&wire::FromBox::InstallSummary {
                hardware: wire::Hardware {
                    model: reported("box"),
                    cores: 8,
                    memory_bytes: 1,
                    architecture: reported("amd64"),
                    disks: Vec::new(),
                    route_tested: true,
                },
            })
            .unwrap();
        sequence
            .to_box(&wire::ToBox::StageImage {
                reference: "image".into(),
                digest: [8; 32],
                sequence: 4,
                signed_manifest: Vec::new(),
                manifest_signature: Vec::new(),
            })
            .unwrap();
        sequence
            .from_box(&wire::FromBox::ImageStaged { challenge: [7; 32] })
            .unwrap();
        sequence.to_box(&approval_message(act)).unwrap();
        if case == Proceed::Refused {
            revoke_keys(&rig.db().await).await;
        }

        let mut ready = [9; 33];
        ready[0] = READY;
        on_box.write_all(&ready).await.unwrap();
        on_box.flush().await.unwrap();
        let BeforeProceed::Ready(asked) = session.await_erase_ready().await.unwrap() else {
            panic!("the box is ready");
        };
        let answered = asked.proceed(&rig.host).await;
        drop(session);
        let mut answer = Vec::new();
        let _ = on_box.read_to_end(&mut answer).await;
        let state = rig.row(&id).await.state;
        if case == Proceed::Recorded {
            answered.unwrap();
            assert_eq!((answer[0], &answer[1..]), (PROCEED, &ready[1..]));
            assert_eq!(state, SetupState::Proceeding);
        } else {
            let why = answered.unwrap_err();
            assert!(matches!(why, HostError::ApprovalKeysChanged), "{why}");
            assert!(answer.is_empty(), "{case:?}");
            assert_eq!(state, SetupState::Approved);
        }
    }
}

#[tokio::test]
async fn proceed_is_not_recorded_if_the_lock_is_held_until_the_box_stops_waiting() {
    let rig = Rig::new().await;
    let (id, _endpoint, session) = rig.ready().await;
    let act = rig.install(&id).await;
    rig.approve(&id, &act).await;
    let store = SealedFileStore::open(&rig.home, rig.key.clone(), Duration::from_secs(10));
    let custody = store.box_setup_custody(rig.machine.clone());
    let (held, wait) = oneshot::channel();
    let answer_by = AnswerBy::within(Duration::from_millis(500));
    let holder = std::thread::spawn(move || {
        custody
            .transact(|_| {
                held.send(()).unwrap();
                while !answer_by.passed() {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Ok(())
            })
            .unwrap();
    });
    wait.await.unwrap();
    assert!(matches!(
        rig.host.record_proceed(&session.link, answer_by).await,
        Err(HostError::StoppedWaiting)
    ));
    holder.join().unwrap();
    assert_eq!(rig.row(&id).await.state, SetupState::Approved);
    rig.host.cancel(&id).await.unwrap();
}

#[tokio::test]
async fn a_removal_report_while_a_ticket_is_made_is_settled_by_the_answer() {
    for refused in [false, true] {
        let rig = Rig::new().await;
        let (id, _endpoint, session) = rig.ready().await;
        let act = rig.join(&id, None).await;
        rig.approve(&id, &act).await;
        if refused {
            *rig.grants.refuse.lock().unwrap() = Some(GrantRefused::RemovalRefused("busy".into()));
        }
        let (hold, reached, go_on) = pause();
        *rig.grants.hold.lock().unwrap() = Some(hold);
        let (ticket, ()) = tokio::join!(rig.host.ticket(&session.link), async {
            reached.await.unwrap();
            assert!(matches!(
                rig.host.stick_removal_reported(&session.link).await,
                Err(HostError::Busy)
            ));
            go_on.send(()).unwrap();
        });
        assert_eq!(ticket.is_err(), refused);
        let reported = rig.host.stick_removal_reported(&session.link).await;
        if refused {
            closed_by(reported, ClosedReason::RemovalMismatch);
        } else {
            reported.unwrap();
            rig.host.joined(&id).await.unwrap();
        }
    }
}

static LOGGED: Mutex<String> = Mutex::new(String::new());

struct Recorder;

impl log::Log for Recorder {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        LOGGED
            .lock()
            .unwrap()
            .push_str(&format!("{}\n", record.args()));
    }

    fn flush(&self) {}
}

#[tokio::test]
async fn no_token_or_hash_reaches_a_file_the_database_a_log_or_an_error() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    log::set_boxed_logger(Box::new(Recorder)).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
    let rig = Rig::new().await;
    let seed = rig.stick().await;
    let id = &seed.setup_id;
    let token = *seed.token.as_bytes();
    let mut said = String::new();
    let wrong = rig.pair(id, &rig.boot_box(id, [1; 32])).await;
    said.push_str(&format!("{:?}\n", wrong.err().unwrap()));
    let endpoint = rig.boot_box(id, token);
    rig.pair(id, &endpoint).await.unwrap();
    rig.pair(id, &endpoint).await.unwrap();
    let used = rig.pair(id, &rig.boot_box(id, token)).await.err().unwrap();
    said.push_str(&format!("{used} {used:?}\n"));
    said.push_str(&format!("{:?}", rig.host.status(id).await.unwrap()));
    let (ticketed, _box, session) = rig.ready().await;
    let act = rig.join(&ticketed, None).await;
    rig.approve(&ticketed, &act).await;
    let ticket = rig.host.ticket(&session.link).await.unwrap();
    assert_eq!(ticket.grant(), GRANT);
    let again = rig.host.join_accepted(&session.link).await.unwrap_err();
    said.push_str(&format!("{again} {again:?}"));
    said.push_str(&format!("{:?}", rig.host.status(&ticketed).await.unwrap()));

    let mut written = said.into_bytes();
    written.extend_from_slice(LOGGED.lock().unwrap().as_bytes());
    let mut names = Vec::new();
    let mut pending = vec![rig.home.clone()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                names.push(path.file_name().unwrap().to_string_lossy().into_owned());
                written.extend(std::fs::read(path).unwrap());
            }
        }
    }
    for expected in ["cairn.db", "secrets.sealed", "box-setup.sealed"] {
        assert!(names.iter().any(|name| name == expected), "{expected}");
    }
    let holds = |form: &[u8]| written.windows(form.len()).any(|window| window == form);
    assert!(holds(id.as_bytes()), "the search reads the database");
    for form in [GRANT.to_owned(), hex::encode(GRANT), STANDARD.encode(GRANT)] {
        assert!(!holds(form.as_bytes()));
    }
    for secret in [token, seed.token.digest()] {
        for form in [
            secret.to_vec(),
            hex::encode(secret).into_bytes(),
            STANDARD.encode(secret).into_bytes(),
            serde_json::to_vec(&secret).unwrap(),
        ] {
            assert!(!holds(&form));
        }
    }
}

#[cfg(unix)]
mod killed {
    use super::*;
    use cairn_secret_store::custody::KeyFileCustody;

    const HOME: &str = "CAIRN_BOX_SETUP_KILL_HOME";

    async fn rig(home: &Path) -> Rig {
        let key = Arc::new(KeyFileCustody::new(home.join("keys").join("data.key")));
        Rig::at(home.to_path_buf(), key).await
    }

    #[tokio::test]
    async fn child() {
        let Some(home) = std::env::var_os(HOME) else {
            return;
        };
        let home = PathBuf::from(home);
        let rig = rig(&home).await;
        let seed = rig.stick().await;
        let (hold, reached, _never) = pause();
        *rig.host.inner.between_writes.lock().unwrap() = Some(hold);
        let endpoint = rig.boot_box(&seed.setup_id, *seed.token.as_bytes());
        let between_the_writes = async {
            reached.await.unwrap();
            let mut out = seed.setup_id.clone().into_bytes();
            out.extend_from_slice(seed.token.as_bytes());
            std::fs::write(home.join("seed.tmp"), out).unwrap();
            std::fs::rename(home.join("seed.tmp"), home.join("seed")).unwrap();
            std::future::pending::<()>().await;
        };
        let _ = tokio::join!(rig.pair(&seed.setup_id, &endpoint), between_the_writes);
    }

    #[tokio::test]
    async fn a_process_killed_between_the_two_writes_has_still_used_the_token() {
        let dir = tempfile::tempdir().unwrap();
        let mut process = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::killed::child"])
            .env(HOME, dir.path())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        while !dir.path().join("seed").exists() {
            assert!(process.try_wait().unwrap().is_none(), "the child ended");
            assert!(started.elapsed() < Duration::from_secs(9), "no write");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        process.kill().unwrap();
        process.wait().unwrap();

        let seed = std::fs::read(dir.path().join("seed")).unwrap();
        let (id, token) = seed.split_at(SETUP_ID_BYTES);
        let id = std::str::from_utf8(id).unwrap();
        let rig = rig(dir.path()).await;
        let left = rig.row(id).await;
        assert_eq!((left.state, left.revision), (SetupState::Waiting, 1));
        let row = rig.host.current(id).await.unwrap();
        assert_eq!((row.state, row.revision), (SetupState::Paired, 2));
        assert!(row.box_pin.is_some());
        assert_eq!(rig.row(id).await, row);
        let second = rig.boot_box(id, token.try_into().unwrap());
        assert!(matches!(
            rig.pair(id, &second).await,
            Err(HostError::StickUsed)
        ));
        assert_eq!(rig.row(id).await.box_pin, row.box_pin);
    }
}

struct TableGrants(Arc<LocalDb>);

impl TableGrants {
    async fn count(&self, consumed: &str) -> i64 {
        self.0
            .query_opt_i64(
                format!(
                    "SELECT COUNT(*) FROM executor_enrollment_grants \
                     WHERE expected_enrolled_endpoint_id LIKE 'box-%' AND consumed_at {consumed}"
                ),
                (),
            )
            .await
            .unwrap()
            .unwrap()
    }
}

#[async_trait::async_trait]
impl GrantIssuer for TableGrants {
    async fn issue(&self, request: GrantRequest) -> Result<Ticket, GrantRefused> {
        use cairn_core_base::account::device_enrollment::{
            revoke_with_outcome, DeviceKind, RevocationOutcome,
        };
        let executor_id = request.act.executor_id();
        if let Some(replaced) = &request.act.target().replaces {
            let outcome = revoke_with_outcome(
                &self.0,
                DeviceKind::Executor,
                replaced,
                "old-device",
                "runner",
            )
            .await
            .map_err(GrantRefused::RemovalRefused)?;
            if outcome == RevocationOutcome::Missing {
                return Err(GrantRefused::RemovalRefused("unknown machine".into()));
            }
        }
        if self.count("IS NOT NULL").await > 0 {
            return Err(GrantRefused::AlreadyUsed);
        }
        self.0
            .execute(
                "DELETE FROM executor_enrollment_grants WHERE expected_enrolled_endpoint_id=?1",
                (executor_id.clone(),),
            )
            .await
            .unwrap();
        cairn_core_base::account::executor_enrollment::create_grant(
            &self.0,
            "runner",
            Some(&executor_id),
            None,
            request.lifetime.as_secs() as i64,
        )
        .await
        .map(Ticket::new)
        .map_err(GrantRefused::Unavailable)
    }
}

#[tokio::test]
async fn the_real_grant_table_holds_one_live_grant_after_the_old_machine_is_revoked() {
    use cairn_core_base::account::executor_enrollment::token_may_open_handshake;
    let mut rig = Rig::new().await;
    let db = Arc::new(rig.db().await);
    let grants = Arc::new(TableGrants(db.clone()));
    rig.host = host(&rig.home, &rig.key, &rig.machine, grants.clone()).await;
    let (id, _endpoint, session) = rig.ready().await;
    let act = rig.join(&id, Some("exec-old")).await;
    rig.approve(&id, &act).await;
    assert!(matches!(
        rig.host.ticket(&session.link).await,
        Err(HostError::Grant(GrantRefused::RemovalRefused(_)))
    ));
    assert_eq!(grants.count("IS NULL").await, 0);

    db.execute_script(
        "INSERT INTO executor_enrollments (device_kind,enrolled_endpoint_id,device_id,\
         runner_device_id,credential_hash,enrolled_at,expires_at,updated_at,executor_name) \
         VALUES ('executor','exec-old','old-device','runner','old',1,9999999999,1,'halo2')"
            .to_owned(),
    )
    .await
    .unwrap();
    let lost = rig.host.ticket(&session.link).await.unwrap();
    let ticket = rig.host.ticket(&session.link).await.unwrap();
    assert_eq!(grants.count("IS NULL").await, 1);
    assert!(!token_may_open_handshake(&db, lost.grant()).await.unwrap());
    assert!(token_may_open_handshake(&db, ticket.grant()).await.unwrap());
    let live_old = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM executor_enrollments WHERE revoked_at IS NULL",
            (),
        )
        .await
        .unwrap();
    assert_eq!(live_old, Some(0));

    db.execute(
        "UPDATE executor_enrollment_grants SET consumed_at=2 WHERE consumed_at IS NULL",
        (),
    )
    .await
    .unwrap();
    assert!(matches!(
        rig.host.ticket(&session.link).await,
        Err(HostError::Grant(GrantRefused::AlreadyUsed))
    ));
}
