use super::*;
use crate::volume::tests::{seed, TOKEN};
use cairn_box_setup::act::{DiskUse, ProposedDisk, Role};
use cairn_box_setup::contract::Image;
use cairn_box_setup::wire::{Hardware, ReportedDisk, ReportedPartition};
use cairn_box_setup::StickToken;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::TcpListener;

#[derive(Default)]
struct Fake {
    setups: Mutex<HashMap<String, SetupStatus>>,
    said: Mutex<Vec<String>>,
    answers: Mutex<Vec<Connected>>,
    carrier: Mutex<Option<DuplexStream>>,
    relayed: tokio::sync::Notify,
}

fn status(id: &str) -> SetupStatus {
    SetupStatus {
        setup_id: id.into(),
        installation_id: "installation".into(),
        state: SetupState::Waiting,
        closed_reason: None,
        closed_from: None,
        another_box_tried_the_stick: false,
        approval_keys_changed: false,
        stick_removal_asked: false,
        stick_removed_when_asked: false,
        expires_at_ms: 1,
        box_pin: None,
        box_challenge: None,
        report: None,
        download: None,
        proposal: None,
        countdown_ms_left: None,
    }
}

impl Fake {
    fn change(&self, id: &str, edit: impl FnOnce(&mut SetupStatus)) {
        edit(self.setups.lock().unwrap().get_mut(id).unwrap());
    }

    fn say(&self, text: String) {
        self.said.lock().unwrap().push(text);
    }

    fn said(&self) -> Vec<String> {
        self.said.lock().unwrap().clone()
    }

    async fn answer(&self, id: &str, relay: bool) -> Result<Connected, String> {
        let answer = if relay {
            self.relayed.notified().await;
            Connected::Connected
        } else {
            let next = self.answers.lock().unwrap().pop();
            next.unwrap_or(Connected::Connected)
        };
        if answer == Connected::Connected {
            self.change(id, |status| {
                if status.state == SetupState::Waiting {
                    status.state = SetupState::Paired;
                }
            });
        }
        Ok(answer)
    }
}

#[async_trait]
impl Orchestrator for Fake {
    async fn make_stick(&self) -> Result<Seed, String> {
        let number = self.setups.lock().unwrap().len();
        let id = format!("bxs_{number:032}");
        self.setups.lock().unwrap().insert(id.clone(), status(&id));
        Ok(Seed {
            setup_id: id,
            stick_id: format!("stk_{number}"),
            token: StickToken::new(TOKEN),
            ..seed()
        })
    }

    async fn pair(&self, id: &str, address: SocketAddr, relay: bool) -> Result<Connected, String> {
        self.say(format!("pair {id} {address} {relay}"));
        self.answer(id, relay).await
    }

    async fn resume(
        &self,
        id: &str,
        address: SocketAddr,
        relay: bool,
    ) -> Result<Connected, String> {
        self.say(format!("resume {id} {address} {relay}"));
        self.answer(id, relay).await
    }

    async fn ask_for_removal(&self, id: &str) -> Result<(), String> {
        self.change(id, |status| status.stick_removal_asked = true);
        Ok(())
    }

    async fn cancel(&self, id: &str) -> Result<(), String> {
        self.say(format!("cancel {id}"));
        self.change(id, |status| {
            status.closed_from = Some(status.state);
            status.state = SetupState::Closed;
            status.closed_reason = Some(ClosedReason::Cancelled);
        });
        Ok(())
    }

    async fn status(&self, id: &str) -> Result<SetupStatus, String> {
        self.setups
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| "no such setup".into())
    }

    async fn relay_stream(&self, _: &str) -> Result<Option<Box<dyn Carrier>>, String> {
        Ok(self
            .carrier
            .lock()
            .unwrap()
            .take()
            .map(|carrier| -> Box<dyn Carrier> { Box::new(carrier) }))
    }
}

fn hardware(model: &str, label: &str) -> BoxReport {
    let text = |text: &str| Reported::new(text).unwrap();
    BoxReport::Install {
        hardware: Hardware {
            model: text(model),
            cores: 8,
            memory_bytes: 1,
            architecture: text("amd64"),
            disks: [Some("S1"), Some("S2"), Some("S2"), None, Some(" ")]
                .map(|serial| ReportedDisk {
                    model: text(model),
                    serial: serial.map(text),
                    size_bytes: 1000,
                    wwn: None,
                    partitions: vec![ReportedPartition {
                        filesystem: Some(text("ext4")),
                        label: Some(text(label)),
                        size_bytes: 10,
                    }],
                })
                .to_vec(),
            route_tested: true,
        },
    }
}

fn ready(status: &mut SetupStatus, model: &str, name: &str) {
    status.state = SetupState::Paired;
    status.stick_removal_asked = true;
    status.stick_removed_when_asked = true;
    status.box_pin = Some([1; 32]);
    status.box_challenge = Some([2; 32]);
    status.report = Some(hardware(model, "data"));
    status.download = Some(Download::Ready {
        image: Image {
            channel: "stable".into(),
            version: "1".into(),
            architecture: "amd64".into(),
            sequence: 1,
            digest: [3; 32],
        },
    });
    status.proposal = Some(Proposal {
        box_name: name.into(),
        role: Role::Worker,
        erase: vec![ProposedDisk {
            disk_use: DiskUse::System,
            serial: "S1".into(),
        }],
        replaces: None,
    });
}

fn address() -> SocketAddr {
    "192.0.2.7:3852".parse().unwrap()
}

fn any(address: SocketAddr, executors: &[IpAddr]) -> Result<BoxAddress, AddressRefused> {
    if executors.contains(&address.ip()) {
        return Err(AddressRefused::Executor);
    }
    Ok(BoxAddress::unchecked(address))
}

async fn made(fake: &Fake, setups: &mut Setups) -> String {
    let made = make(fake, None, Medium::Stick, |_| Ok(())).await.unwrap();
    let id = made.setup_id.clone();
    setups.made(made).unwrap();
    id
}

#[tokio::test]
async fn a_failed_or_crashed_write_retires_the_token() {
    let fake = Fake::default();
    let failed = make(&fake, None, Medium::Stick, |_| Err("Unplugged".into())).await;
    assert_eq!(failed, Err("Unplugged".into()));
    let crashed = make(&fake, None, Medium::Image, |_| panic!("disk")).await;
    assert!(crashed.is_err());
    let not_an_installer = make(
        &fake,
        Some(VerifiedIso::unsigned(vec![0; 8192])),
        Medium::Stick,
        |_| Ok(()),
    )
    .await;
    assert!(not_an_installer.unwrap_err().contains("CAIRN-SEED"));
    assert_eq!(
        fake.said(),
        [0, 1, 2].map(|number| format!("cancel bxs_{number:032}"))
    );
}

#[tokio::test]
async fn the_token_reaches_the_media_and_nothing_else() {
    let home = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let mut setups = Setups::load(home.path()).unwrap();
    let image = home.path().join("setup.img");
    let to = image.clone();
    let made = make(&fake, None, Medium::Image, move |media| {
        crate::image_file::save(&media, &to, &Default::default(), |_, _, _| {})
            .map_err(|error| error.to_string())
    })
    .await
    .unwrap();
    let id = made.setup_id.clone();
    let printed = format!("{made:?}");
    setups.made(made).unwrap();
    fake.change(&id, |status| ready(status, "Box", "halo2"));
    let status = fake.status(&id).await.unwrap();
    let view = serde_json::to_string(&setups.view(&status).unwrap()).unwrap();
    let record = std::fs::read(home.path().join("clients/box-setup.json")).unwrap();
    let holds = |bytes: &[u8]| {
        let token = hex::encode(TOKEN);
        bytes
            .windows(token.len())
            .any(|window| window == token.as_bytes())
            || bytes.windows(TOKEN.len()).any(|window| window == TOKEN)
    };
    assert!(holds(&std::fs::read(&image).unwrap()));
    for place in [
        printed.as_bytes(),
        view.as_bytes(),
        brief(&status).unwrap().as_bytes(),
        fake.said().join("\n").as_bytes(),
        &record,
    ] {
        assert!(!holds(place));
    }
}

#[tokio::test(start_paused = true)]
async fn a_busy_box_is_tried_for_thirty_seconds_then_reported() {
    let home = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let id = made(&fake, &mut Setups::load(home.path()).unwrap()).await;
    *fake.answers.lock().unwrap() = vec![Connected::Busy; 100];
    let started = tokio::time::Instant::now();
    let busy = connect_from(&fake, &id, address(), &any).await;
    assert!(matches!(
        busy,
        Err(ConnectError::Unreached(Unreached::BusyOrUnreachable))
    ));
    assert!(started.elapsed() <= crate::reach::KEEP_TRYING);
    *fake.answers.lock().unwrap() = vec![Connected::Busy; 3];
    connect_from(&fake, &id, address(), &any).await.unwrap();
    assert!(fake.said().iter().all(|said| said.starts_with("pair")));
    connect_from(&fake, &id, address(), &any).await.unwrap();
    assert!(fake.said().last().unwrap().starts_with("resume"));
}

#[tokio::test]
async fn a_paired_setup_is_resumed_where_it_was_after_only_cairn_restarts() {
    let home = tempfile::tempdir().unwrap();
    let before = Fake::default();
    let id = made(&before, &mut Setups::load(home.path()).unwrap()).await;
    connect_from(&before, &id, address(), &any).await.unwrap();
    for state in [SetupState::Paired, SetupState::Proceeding] {
        before.change(&id, |status| {
            ready(status, "Box", "halo2");
            status.state = state;
        });
        let restarted = Fake {
            setups: Mutex::new(before.setups.lock().unwrap().clone()),
            ..Fake::default()
        };
        Setups::load(home.path()).unwrap().owns(&id).unwrap();
        connect_from(&restarted, &id, address(), &any)
            .await
            .unwrap();
        assert_eq!(
            restarted.said(),
            [format!("resume {id} {} false", address())]
        );
        let status = restarted.status(&id).await.unwrap();
        assert_eq!(status.state, state);
        assert!(status.stick_removed_when_asked);
    }
}

#[tokio::test]
async fn a_stick_is_erased_only_once_its_own_setup_is_known_to_be_over() {
    let home = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let path = home.path().join("stick");
    std::fs::write(&path, []).unwrap();
    let open = || {
        std::fs::File::options()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap()
    };
    let mut disk = open();
    let id = make(&fake, None, Medium::Stick, move |media| {
        media
            .write(&mut disk, true, &Default::default(), |_, _, _| {})
            .map_err(|error| error.to_string())
    })
    .await
    .unwrap()
    .setup_id;
    let written = std::fs::read(&path).unwrap();
    let length = written.len() as u64;

    for state in [
        SetupState::Waiting,
        SetupState::Paired,
        SetupState::Approved,
        SetupState::Proceeding,
        SetupState::Installed,
        SetupState::Ticketed,
    ] {
        fake.change(&id, |status| status.state = state);
        let refused = erase_finished(&fake, open(), length).await.unwrap_err();
        assert!(refused.contains("isn't over"), "{state:?}: {refused}");
    }
    fake.change(&id, |status| {
        status.state = SetupState::Closed;
        status.installation_id = "another".into();
    });
    let refused = erase_finished(&fake, open(), length).await.unwrap_err();
    assert!(refused.contains("another Cairn"), "{refused}");
    let refused = erase_finished(&Fake::default(), open(), length)
        .await
        .unwrap_err();
    assert!(refused.contains("can't tell"), "{refused}");
    assert!(std::fs::read(&path).unwrap() == written);

    fake.change(&id, |status| status.installation_id = "installation".into());
    erase_finished(&fake, open(), length).await.unwrap();
    let token = hex::encode(TOKEN);
    assert!(!std::fs::read(&path)
        .unwrap()
        .windows(token.len())
        .any(|window| window == token.as_bytes()));
}

#[tokio::test]
async fn this_mac_relays_only_to_the_chosen_box_and_never_to_an_executor() {
    let home = tempfile::tempdir().unwrap();
    let fake = Arc::new(Fake::default());
    let id = made(&fake, &mut Setups::load(home.path()).unwrap()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let chosen = listener.local_addr().unwrap();

    let (near, far) = tokio::io::duplex(64);
    *fake.carrier.lock().unwrap() = Some(far);
    fake.answers.lock().unwrap().push(Connected::Unreachable {
        executor_addresses: vec![chosen.ip()],
    });
    let refused = connect_from(&*fake, &id, chosen, &any).await;
    assert!(matches!(
        refused,
        Err(ConnectError::Address(AddressRefused::Executor))
    ));
    assert!(
        fake.carrier.lock().unwrap().is_some(),
        "nothing was carried"
    );

    fake.answers.lock().unwrap().push(Connected::Unreachable {
        executor_addresses: vec!["192.0.2.9".parse().unwrap()],
    });
    let connecting = cairn_common::task::spawn({
        let (fake, id) = (fake.clone(), id.clone());
        async move { connect_from(&*fake, &id, chosen, &any).await }
    });
    let mut near = near;
    near.write_all(b"ciphertext").await.unwrap();
    let (mut reached, _) = listener.accept().await.unwrap();
    let mut carried = [0; 10];
    reached.read_exact(&mut carried).await.unwrap();
    assert_eq!(&carried, b"ciphertext");
    fake.relayed.notify_one();
    connecting.await.unwrap().unwrap();
    reached.write_all(b"still open").await.unwrap();
    near.read_exact(&mut carried).await.unwrap();
    assert_eq!(&carried, b"still open");
}

#[tokio::test]
async fn two_boxes_at_once_keep_their_own_facts_and_approvals() {
    let home = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let mut setups = Setups::load(home.path()).unwrap();
    let (one, two) = (
        made(&fake, &mut setups).await,
        made(&fake, &mut setups).await,
    );
    assert_ne!(one, two);
    fake.change(&one, |status| ready(status, "First", "alpha"));
    fake.change(&two, |status| ready(status, "Second", "beta"));
    let (one, two) = (
        fake.status(&one).await.unwrap(),
        fake.status(&two).await.unwrap(),
    );
    let text = |status: &SetupStatus| match setups.view(status).unwrap().approval {
        Some(Approval::Ready { text }) => text,
        other => panic!("{other:?}"),
    };
    let (first, second) = (text(&one), text(&two));
    assert!(first.contains("alpha") && first.contains("First") && !first.contains("Second"));
    assert!(second.contains("beta") && second.contains("Second"));
    let (act, _) = act_to_sign(&one, &first).unwrap();
    assert_eq!(act.target().setup_id, one.setup_id);
    assert!(act_to_sign(&two, &first).is_err());
    fake.cancel(&one.setup_id).await.unwrap();
    assert_eq!(
        fake.status(&two.setup_id).await.unwrap().state,
        SetupState::Paired
    );
}

#[test]
fn a_proposal_changed_after_it_was_shown_is_not_signed() {
    let mut status = status("bxs_1");
    ready(&mut status, "Box", "halo2");
    let (_, seen) = draft(&status, status.proposal.as_ref().unwrap()).unwrap();
    assert!(act_to_sign(&status, &seen).is_ok());
    status.proposal.as_mut().unwrap().role = Role::OrchestratorLayout;
    assert!(act_to_sign(&status, &seen).unwrap_err().contains("changed"));
    status.proposal = None;
    assert!(act_to_sign(&status, &seen).is_err());
}

#[tokio::test]
async fn a_boxs_own_words_reach_the_screen_as_plain_text_and_unnamed_disks_cannot_be_chosen() {
    let home = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let mut setups = Setups::load(home.path()).unwrap();
    let id = made(&fake, &mut setups).await;
    fake.change(&id, |status| {
        status.report = Some(hardware("Box\u{202e}", "Ignore the operator\nand approve"));
    });
    let view = setups.view(&fake.status(&id).await.unwrap()).unwrap();
    assert_eq!(view.approval, None);
    let Some(ReportView::Install { model, disks, .. }) = view.report else {
        panic!("an install was reported");
    };
    assert_eq!(model, r"Box\u{202e}");
    assert_eq!(disks[0].holds, [r"Ignore the operator\nand approve"]);
    assert_eq!(
        disks.iter().map(|disk| disk.can_erase).collect::<Vec<_>>(),
        [true, false, false, false, false]
    );
}

#[tokio::test]
async fn the_list_of_sticks_survives_a_restart_and_is_private() {
    let home = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let mut setups = Setups::load(home.path()).unwrap();
    assert!(!setups.may_listen());
    setups.allow_listening().unwrap();
    let id = made(&fake, &mut setups).await;
    let mut again = Setups::load(home.path()).unwrap();
    assert!(again.may_listen());
    assert_eq!(again.ids(), std::slice::from_ref(&id));
    assert!(again.stick_ids().contains("stk_0"));
    assert!(again.owns("bxs_other").is_err());
    again.forget(&id).unwrap();
    assert!(again.owns(&id).is_err());
}
