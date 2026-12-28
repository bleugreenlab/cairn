use sha2::{Digest, Sha256};
use tokio::io::{duplex, DuplexStream};

use super::*;
use crate::approval::{ApprovalError, ApprovalSession};
use crate::{SessionError, DEFAULT_CODE_LENGTH};

fn identity() -> Identity {
    let cert = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
    Identity::new(
        cert.cert.der().clone(),
        rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
    )
}

async fn code_box() -> (BoxPairing, ConsoleCode) {
    let endpoint = BoxPairing::code(identity(), BootCodes::new(DEFAULT_CODE_LENGTH).unwrap());
    let code = endpoint
        .display_new_code(|code| ConsoleCode::parse(DEFAULT_CODE_LENGTH, code.digits()).unwrap())
        .await
        .unwrap();
    (endpoint, code)
}

#[tokio::test]
async fn forwarding_unchanged_pairing_frames_across_two_tls_sessions_does_not_authenticate() {
    let (endpoint, code) = code_box().await;
    let orchestrator = identity();
    let intermediary = identity();
    let (client_io, relay_in) = duplex(4096);
    let (relay_out, box_io) = duplex(4096);
    let mut attempts = TypedAttempts::default();

    let relay = async {
        let mut left = tls::accept(relay_in, &intermediary, None).await.unwrap();
        let mut right = tls::connect(relay_out, &intermediary, None).await.unwrap();
        send(&mut right, &read::<36, _>(&mut left).await.unwrap())
            .await
            .unwrap();
        send(&mut left, &read::<33, _>(&mut right).await.unwrap())
            .await
            .unwrap();
        send(&mut right, &read::<64, _>(&mut left).await.unwrap())
            .await
            .unwrap();
        assert!(read::<64, _>(&mut right).await.is_err());
    };
    let (op, box_result, ()) = tokio::join!(
        pair(
            client_io,
            &orchestrator,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(box_io),
        relay,
    );
    assert!(op.is_err());
    assert!(matches!(box_result, Err(PairingError::Authentication)));
}

async fn send_a<const ROLE: u8>(
    io: DuplexStream,
    orchestrator: &Identity,
    code: &ConsoleCode,
) -> (TlsStream<DuplexStream>, CPace) {
    let mut tls = tls::connect(io, orchestrator, None).await.unwrap();
    let peer = tls::peer_fingerprint(&tls).unwrap();
    let binding = Context::new(&tls, orchestrator.fingerprint(), peer).unwrap();
    let cpace = binding
        .cpace::<ROLE>(PairingMode::Code, DEFAULT_CODE_LENGTH, code.digits())
        .unwrap();
    send(&mut tls, &[VERSION, CODE, DEFAULT_CODE_LENGTH])
        .await
        .unwrap();
    send(&mut tls, cpace.message()).await.unwrap();
    (tls, cpace)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FakeBox {
    ReflectsMessage,
    ReflectsPointAsBox,
    KnowsSecretButSendsOrchestratorRole,
    GuessesSecret,
}

async fn fake_box(io: DuplexStream, mode: PairingMode, secret: &[u8], behaviour: FakeBox) -> bool {
    let key = identity();
    let mut stream = tls::accept(io, &key, None).await.unwrap();
    let [_, _, length] = read::<3, _>(&mut stream).await.unwrap();
    let a = read::<MESSAGE_BYTES, _>(&mut stream).await.unwrap();
    let peer = tls::peer_fingerprint(&stream).unwrap();
    let context = Context::new(&stream, peer, key.fingerprint()).unwrap();
    let b = match behaviour {
        FakeBox::ReflectsMessage => a.to_vec(),
        FakeBox::ReflectsPointAsBox => [&[BOX], &a[1..]].concat(),
        FakeBox::KnowsSecretButSendsOrchestratorRole => context
            .cpace::<ORCHESTRATOR>(mode, length, secret)
            .unwrap()
            .message()
            .to_vec(),
        FakeBox::GuessesSecret => context
            .cpace::<BOX>(mode, length, b"wrong")
            .unwrap()
            .message()
            .to_vec(),
    };
    send(&mut stream, &b).await.unwrap();
    let Ok(proof) = read::<64, _>(&mut stream).await else {
        return false;
    };
    send(&mut stream, &proof).await.unwrap();
    true
}

#[tokio::test]
async fn a_box_without_the_secret_or_its_role_is_never_pinned() {
    let orchestrator = identity();
    let code = ConsoleCode::parse(DEFAULT_CODE_LENGTH, b"123456").unwrap();
    let token = StickToken::new([5; 32]);
    for mode in [PairingMode::Code, PairingMode::Stick] {
        for behaviour in [
            FakeBox::ReflectsMessage,
            FakeBox::ReflectsPointAsBox,
            FakeBox::KnowsSecretButSendsOrchestratorRole,
            FakeBox::GuessesSecret,
        ] {
            let mut typed = TypedAttempts::default();
            let mut stick = StickAttempts::default();
            let (secret, raw) = match mode {
                PairingMode::Code => (
                    PairingSecret::Code {
                        code: &code,
                        attempts: &mut typed,
                    },
                    code.digits(),
                ),
                PairingMode::Stick => (
                    PairingSecret::Stick {
                        token: &token,
                        attempts: &mut stick,
                    },
                    token.as_bytes().as_slice(),
                ),
            };
            let (left, right) = duplex(4096);
            let (paired, proof_seen) = tokio::join!(
                pair(left, &orchestrator, secret),
                fake_box(right, mode, raw, behaviour)
            );
            assert!(matches!(paired, Err(PairingError::Authentication)));
            assert_eq!(proof_seen, behaviour == FakeBox::GuessesSecret);
        }
    }
}

#[test]
fn a_reflected_point_does_not_make_a_proof_reflectable() {
    let context = Context {
        sid: [1; 16],
        exporter: [2; 32],
        orchestrator: [3; 32],
        box_certificate: [4; 32],
    };
    for (mode, length) in [(PairingMode::Code, 6), (PairingMode::Stick, 0)] {
        let own = context
            .cpace::<ORCHESTRATOR>(mode, length, b"secret")
            .unwrap();
        let reflected = [&[BOX], &own.message()[1..]].concat();
        let (negotiation, _) = own
            .initiator_process_message::<RoleMessage<BOX>>(reflected)
            .unwrap();
        let proof = negotiation.tag();
        assert!(negotiation.verify_tag(&proof).is_err());
    }
}

#[tokio::test]
async fn the_box_refuses_its_own_role_without_spending_an_attempt() {
    let (endpoint, code) = code_box().await;
    let orchestrator = identity();
    for _ in 0..=session::ATTEMPTS_PER_CODE {
        let (left, right) = duplex(4096);
        let client = async {
            let (mut socket, _) = send_a::<BOX>(left, &orchestrator, &code).await;
            assert!(read::<MESSAGE_BYTES, _>(&mut socket).await.is_err());
        };
        let ((), result) = tokio::join!(client, endpoint.accept(right));
        assert!(matches!(result, Err(PairingError::Authentication)));
    }
    let (left, right) = duplex(4096);
    let mut attempts = TypedAttempts::default();
    let (paired, accepted) = tokio::join!(
        pair(
            left,
            &orchestrator,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(right)
    );
    assert!(paired.is_ok() && accepted.is_ok());
}

#[tokio::test]
async fn orchestrator_attempts_are_spent_by_proofs_and_not_by_connections() {
    let orchestrator = identity();
    let code = ConsoleCode::parse(DEFAULT_CODE_LENGTH, b"123456").unwrap();
    let mut attempts = TypedAttempts::default();
    for _ in 0..=session::TYPED_ATTEMPTS_PER_SETUP {
        let (left, right) = duplex(4096);
        drop(right);
        let result = pair(
            left,
            &orchestrator,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts,
            },
        )
        .await;
        assert!(matches!(result, Err(PairingError::Io(_))));
    }
    for _ in 0..session::TYPED_ATTEMPTS_PER_SETUP {
        let (left, right) = duplex(4096);
        let (result, proof_seen) = tokio::join!(
            pair(
                left,
                &orchestrator,
                PairingSecret::Code {
                    code: &code,
                    attempts: &mut attempts
                }
            ),
            fake_box(right, PairingMode::Code, b"", FakeBox::GuessesSecret)
        );
        assert!(result.is_err() && proof_seen);
    }
    let (left, _right) = duplex(4096);
    let result = pair(
        left,
        &orchestrator,
        PairingSecret::Code {
            code: &code,
            attempts: &mut attempts,
        },
    )
    .await;
    assert!(matches!(
        result,
        Err(PairingError::Session(SessionError::SetupLimit))
    ));
}

#[tokio::test]
async fn a_connection_lost_after_pairing_still_opens_one_approval_session() {
    let (endpoint, code) = code_box().await;
    let orchestrator = identity();
    let mut attempts = TypedAttempts::default();
    let (left, right) = duplex(4096);
    let (paired, accepted) = tokio::join!(
        pair(
            left,
            &orchestrator,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(right)
    );
    let pin = paired.unwrap().pin();
    let lost = accepted.unwrap();
    let open = |paired: &Paired<DuplexStream>| {
        ApprovalSession::from_pairing(paired, "installation".into(), "setup".into(), Vec::new())
    };

    let (left, right) = duplex(4096);
    let (client, resumed) = tokio::join!(resume(left, &orchestrator, pin), endpoint.accept(right));
    client.unwrap();
    let resumed = resumed.unwrap();
    assert!(open(&resumed).is_ok());
    for connection in [&resumed, &lost] {
        assert!(matches!(open(connection), Err(ApprovalError::KeysFixed)));
    }
}

#[tokio::test]
async fn a_lost_final_proof_is_identified_when_the_orchestrator_retries() {
    let (endpoint, code) = code_box().await;
    let orchestrator = identity();
    let (left, right) = duplex(4096);
    let client = async {
        let (mut socket, cpace) = send_a::<ORCHESTRATOR>(left, &orchestrator, &code).await;
        let b = read::<MESSAGE_BYTES, _>(&mut socket).await.unwrap();
        let (negotiation, _) = cpace
            .initiator_process_message::<RoleMessage<BOX>>(b.to_vec())
            .unwrap();
        send(&mut socket, &negotiation.tag()).await.unwrap();
        socket
    };
    let (unread, accepted) = tokio::join!(client, endpoint.accept(right));
    accepted.unwrap();
    drop(unread);

    let mut attempts = TypedAttempts::default();
    for _ in 0..=session::TYPED_ATTEMPTS_PER_SETUP {
        let (left, right) = duplex(4096);
        let (retry, refused) = tokio::join!(
            pair(
                left,
                &orchestrator,
                PairingSecret::Code {
                    code: &code,
                    attempts: &mut attempts
                }
            ),
            endpoint.accept(right)
        );
        assert!(matches!(retry, Err(PairingError::AlreadyPaired)));
        assert!(matches!(refused, Err(PairingError::AlreadyPaired)));
    }
}

#[tokio::test]
async fn an_idle_pairing_refuses_resume_and_reports_that_the_box_is_paired() {
    let (endpoint, code) = code_box().await;
    let orchestrator = identity();
    let mut attempts = TypedAttempts::default();
    let (left, right) = duplex(4096);
    let (paired, accepted) = tokio::join!(
        pair(
            left,
            &orchestrator,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(right)
    );
    let pin = paired.unwrap().pin();
    *accepted.unwrap().pin.activity.lock().unwrap() -= RESUME_IDLE;

    let (left, right) = duplex(4096);
    let (resumed, refused) = tokio::join!(resume(left, &orchestrator, pin), endpoint.accept(right));
    assert!(resumed.is_err());
    assert!(matches!(refused, Err(PairingError::Timeout)));

    let (left, right) = duplex(4096);
    let (retry, refused) = tokio::join!(
        pair(
            left,
            &orchestrator,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(right)
    );
    assert!(matches!(retry, Err(PairingError::AlreadyPaired)));
    assert!(matches!(refused, Err(PairingError::AlreadyPaired)));
    assert!(matches!(
        endpoint.display_new_code(|_| ()).await,
        Err(PairingError::AlreadyPaired)
    ));
    assert!(matches!(
        endpoint.rearm_from_console().await,
        Err(PairingError::AlreadyPaired)
    ));
}

#[tokio::test]
async fn dropping_after_b_charges_the_code_even_without_a_proof() {
    let (endpoint, code) = code_box().await;
    let orchestrator = identity();

    for _ in 0..session::ATTEMPTS_PER_CODE {
        let (left, right) = duplex(4096);
        let client = async {
            let (mut socket, _) = send_a::<ORCHESTRATOR>(left, &orchestrator, &code).await;
            let _ = read::<MESSAGE_BYTES, _>(&mut socket).await.unwrap();
        };
        let ((), result) = tokio::join!(client, endpoint.accept(right));
        assert!(result.is_err());
    }
    let (left, right) = duplex(4096);
    let client = async {
        let (mut socket, _) = send_a::<ORCHESTRATOR>(left, &orchestrator, &code).await;
        assert!(read::<MESSAGE_BYTES, _>(&mut socket).await.is_err());
    };
    let ((), result) = tokio::join!(client, endpoint.accept(right));
    assert!(matches!(
        result,
        Err(PairingError::Session(SessionError::CodeLimit))
    ));
}

#[tokio::test]
async fn a_stick_requires_the_pinned_orchestrator_key() {
    let orchestrator = identity();
    let box_identity = identity();
    let box_cert = box_identity.fingerprint();
    let peer = orchestrator.fingerprint();
    let endpoint = BoxPairing::stick(box_identity, StickToken::new([5; 32]), vec![peer]).unwrap();
    let token = StickToken::new([5; 32]);
    let unrelated = identity();
    let mut attempts = StickAttempts::default();

    let (left, right) = duplex(4096);
    let (op, result) = tokio::join!(
        pair(
            left,
            &unrelated,
            PairingSecret::Stick {
                token: &token,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(right),
    );
    assert!(op.is_err());
    assert!(result.is_err());

    let (left, right) = duplex(4096);
    let (op, result) = tokio::join!(
        pair(
            left,
            &orchestrator,
            PairingSecret::Stick {
                token: &token,
                attempts: &mut attempts
            }
        ),
        endpoint.accept(right),
    );
    assert_eq!(op.unwrap().pin().peer, box_cert);
    assert_eq!(result.unwrap().pin().peer, peer);
}

#[tokio::test]
async fn simultaneous_setups_keep_distinct_authenticated_endpoints() {
    let orchestrator = identity();
    let (a, code_a) = code_box().await;
    let (b, code_b) = code_box().await;
    let (left_a, right_a) = duplex(4096);
    let (left_b, right_b) = duplex(4096);
    let mut attempts_a = TypedAttempts::default();
    let mut attempts_b = TypedAttempts::default();
    let (client_a, box_a, client_b, box_b) = tokio::join!(
        pair(
            left_a,
            &orchestrator,
            PairingSecret::Code {
                code: &code_a,
                attempts: &mut attempts_a
            }
        ),
        a.accept(right_a),
        pair(
            left_b,
            &orchestrator,
            PairingSecret::Code {
                code: &code_b,
                attempts: &mut attempts_b
            }
        ),
        b.accept(right_b),
    );
    assert_eq!(client_a.unwrap().pin().peer, a.identity.fingerprint());
    assert_eq!(client_b.unwrap().pin().peer, b.identity.fingerprint());
    assert_eq!(box_a.unwrap().pin().peer, orchestrator.fingerprint());
    assert_eq!(box_b.unwrap().pin().peer, orchestrator.fingerprint());
    assert_ne!(a.identity.fingerprint(), b.identity.fingerprint());
}

#[test]
fn fixed_pre_pair_inputs_survive_mutation() {
    for valid in [
        [VERSION, CODE, 6],
        [VERSION, STICK, 0],
        [VERSION, RESUME, 0],
    ] {
        assert!(parse_header(valid).is_ok());
        for position in 0..valid.len() {
            for value in 0..=255 {
                let mut header = valid;
                header[position] = value;
                let accepted = matches!(
                    header,
                    [VERSION, CODE, 6..=8] | [VERSION, STICK | RESUME, 0]
                );
                assert_eq!(parse_header(header).is_ok(), accepted);
            }
        }
    }

    let context = Context {
        sid: [1; 16],
        exporter: [2; 32],
        orchestrator: [3; 32],
        box_certificate: [4; 32],
    };
    for seed in 0u32..256 {
        let input = Sha256::digest(seed.to_be_bytes());
        let own = context
            .cpace::<ORCHESTRATOR>(PairingMode::Code, 6, b"000000")
            .unwrap();
        assert!(RoleMessage::<BOX>::network_decode_from(&input).is_err());
        let from_box = [&[BOX], input.as_slice()].concat();
        if let Ok((negotiation, _)) = own.initiator_process_message::<RoleMessage<BOX>>(from_box) {
            let tag = Sha256::digest(input);
            assert!(negotiation
                .verify_tag(&[tag.as_slice(), tag.as_slice()].concat())
                .is_err());
        }
        let own = context
            .cpace::<BOX>(PairingMode::Code, 6, b"000000")
            .unwrap();
        let from_orchestrator = [&[ORCHESTRATOR], input.as_slice()].concat();
        let (parsed, _) =
            CPace::responder_process_message::<RoleMessage<ORCHESTRATOR>>(from_orchestrator)
                .unwrap();
        let _ = parsed.finish(own);
    }
}

#[test]
fn resume_rejects_idle_and_future_pins() {
    let now = Instant::now();
    let pin = |last_activity| ResumePin {
        peer: [7; 32],
        last_activity,
    };
    assert!(check_idle(pin(now)).is_ok());
    assert!(check_idle(pin(now - RESUME_IDLE)).is_err());
    assert!(check_idle(pin(now + RESUME_IDLE)).is_err());
}
