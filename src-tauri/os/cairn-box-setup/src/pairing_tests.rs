use tokio::io::{duplex, DuplexStream};

use super::*;
use crate::approval::{ApprovalError, ApprovalSession};
use crate::approval_keys::tests::security_key;
use crate::wire::PinnedKey;

pub(crate) const SETUP: &str = "bxs_0123456789abcdef0123456789abcdef";
pub(crate) const TOKEN: [u8; 32] = [0xA7; 32];

pub(crate) fn identity() -> Identity {
    let cert = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
    Identity::new(
        cert.cert.der().clone(),
        rustls::pki_types::PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
    )
}

pub(crate) fn stick_box_for(
    orchestrator: &Identity,
    installation_id: &str,
    keys: &[PinnedKey],
) -> BoxPairing {
    BoxPairing::new(
        identity(),
        SETUP,
        &StickToken::new(TOKEN),
        vec![orchestrator.fingerprint()],
        crate::approval_keys_digest(installation_id, keys).unwrap(),
    )
    .unwrap()
}

pub(crate) fn stick_box(orchestrator: &Identity) -> BoxPairing {
    stick_box_for(
        orchestrator,
        "installation",
        &[security_key(1), security_key(2)],
    )
}

fn leave_idle(paired: &Paired<DuplexStream>) {
    let mut activity = paired.pin.activity.lock().unwrap();
    *activity = activity.map(|tick| tick.shifted(-(RESUME_IDLE.as_millis() as i64)));
}

async fn admit(offer: Offer) -> Result<Offer, PairingError> {
    if offer.setup_id == SETUP && offer.token_digest == StickToken::new(TOKEN).digest() {
        Ok(offer)
    } else {
        Err(PairingError::Refused)
    }
}

pub(crate) async fn pair_with(
    orchestrator: &Identity,
    endpoint: &BoxPairing,
) -> (
    Result<(Paired<DuplexStream>, Offer), PairingError>,
    Result<Paired<DuplexStream>, PairingError>,
) {
    let (left, right) = duplex(4096);
    tokio::join!(pair(left, orchestrator, admit), endpoint.accept(right))
}

#[tokio::test]
async fn the_box_and_orchestrator_pin_each_other() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    let (paired, offer) = paired.unwrap();
    assert_eq!(paired.pin().peer, endpoint.identity.fingerprint());
    assert_eq!(offer.box_pin, endpoint.identity.fingerprint());
    assert_eq!(accepted.unwrap().pin().peer, orchestrator.fingerprint());
}

#[tokio::test]
async fn a_relay_with_its_own_certificates_learns_no_token_and_pairs_nothing() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let relay = identity();
    let (client_io, relay_in) = duplex(4096);
    let (relay_out, box_io) = duplex(4096);
    let between = async {
        let mut left = tls::accept(relay_in, &relay, vec![orchestrator.fingerprint()])
            .await
            .unwrap();
        let request = read::<2, _>(&mut left).await.unwrap();
        let mut learned = Vec::new();
        if let Ok(mut right) = tls::connect(relay_out, &relay, None).await {
            let _ = send(&mut right, &request).await;
            let _ = right.read_to_end(&mut learned).await;
        }
        assert!(learned.is_empty());
        let mut guess = [0; OFFER_BYTES];
        guess[..SETUP_ID_BYTES].copy_from_slice(SETUP.as_bytes());
        send(&mut left, &guess).await.unwrap();
        assert_eq!(read::<1, _>(&mut left).await.unwrap(), [REFUSED]);
    };
    let (paired, accepted, ()) = tokio::join!(
        pair(client_io, &orchestrator, admit),
        endpoint.accept(box_io),
        between
    );
    assert!(matches!(paired, Err(PairingError::Refused)));
    assert!(accepted.is_err());
    assert!(endpoint.paired.lock().await.is_none());
}

#[tokio::test]
async fn a_lost_acceptance_is_answered_again_for_the_same_box() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (left, right) = duplex(4096);
    let lost = async {
        let mut stream = tls::connect(left, &orchestrator, None).await.unwrap();
        send(&mut stream, &[VERSION, PAIR]).await.unwrap();
        read::<OFFER_BYTES, _>(&mut stream).await.unwrap();
    };
    let ((), accepted) = tokio::join!(lost, endpoint.accept(right));
    assert!(accepted.is_err());
    for _ in 0..2 {
        let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
        assert_eq!(
            paired.unwrap().0.pin().peer,
            endpoint.identity.fingerprint()
        );
        accepted.unwrap();
    }
}

#[tokio::test]
async fn a_refused_or_undecided_offer_leaves_the_box_unpaired() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (left, right) = duplex(4096);
    let refuse = |_| async { Err::<(), _>(PairingError::Refused) };
    let (paired, accepted) =
        tokio::join!(pair(left, &orchestrator, refuse), endpoint.accept(right));
    assert!(matches!(paired, Err(PairingError::Refused)));
    assert!(matches!(accepted, Err(PairingError::Refused)));
    assert!(endpoint.paired.lock().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_decision_still_pending_at_the_deadline_is_never_called_accepted() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (left, right) = duplex(4096);
    let pending = |_| std::future::pending::<Result<(), PairingError>>();
    let (paired, accepted) =
        tokio::join!(pair(left, &orchestrator, pending), endpoint.accept(right));
    assert!(matches!(paired, Err(PairingError::Timeout)));
    assert!(accepted.is_err());
    assert!(endpoint.paired.lock().await.is_none());
}

#[tokio::test]
async fn a_connection_lost_after_pairing_still_opens_one_approval_session() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    let pin = paired.unwrap().0.pin();
    let lost = accepted.unwrap();
    let open = |paired: &Paired<DuplexStream>| {
        let keys = vec![security_key(1), security_key(2)];
        ApprovalSession::from_pairing(paired, "installation".into(), SETUP.into(), keys)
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
async fn a_box_takes_only_the_setup_and_approval_keys_its_stick_names() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (client, accepted) = pair_with(&orchestrator, &endpoint).await;
    let _client = client.unwrap();
    let accepted = accepted.unwrap();
    let open = |installation: &str, setup: &str, keys: &[u8]| {
        let keys = keys.iter().copied().map(security_key).collect();
        ApprovalSession::from_pairing(&accepted, installation.into(), setup.into(), keys)
    };
    for keys in [&[][..], &[3], &[1], &[1, 3], &[1, 2, 3], &[1, 2, 2]] {
        assert!(matches!(
            open("installation", SETUP, keys),
            Err(ApprovalError::Keys)
        ));
    }
    assert!(matches!(
        open("another", SETUP, &[1, 2]),
        Err(ApprovalError::Keys)
    ));
    assert!(matches!(
        open("installation", "bxs_other", &[1, 2]),
        Err(ApprovalError::Target)
    ));
    assert!(open("installation", SETUP, &[2, 1]).is_ok());
}

#[tokio::test]
async fn an_unpaired_or_idle_box_refuses_to_resume() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let pin = ResumePin::from_stored(endpoint.identity.fingerprint(), Duration::ZERO);
    let (left, right) = duplex(4096);
    let (resumed, refused) = tokio::join!(resume(left, &orchestrator, pin), endpoint.accept(right));
    assert!(matches!(resumed, Err(PairingError::Refused)));
    assert!(matches!(refused, Err(PairingError::Refused)));

    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    paired.unwrap();
    leave_idle(&accepted.unwrap());
    let (left, right) = duplex(4096);
    let (resumed, refused) = tokio::join!(resume(left, &orchestrator, pin), endpoint.accept(right));
    assert!(resumed.is_err());
    assert!(matches!(refused, Err(PairingError::Timeout)));
}

#[tokio::test]
async fn an_idle_box_refuses_a_repeated_pair_and_offers_no_token() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    paired.unwrap();
    leave_idle(&accepted.unwrap());
    for _ in 0..2 {
        let (left, right) = duplex(4096);
        let unasked = |_| async { panic!("an idle box sent its token") };
        let (paired, accepted) = tokio::join!(
            pair::<_, (), PairingError, _, _>(left, &orchestrator, unasked),
            endpoint.accept(right)
        );
        assert!(paired.is_err());
        assert!(matches!(accepted, Err(PairingError::Timeout)));
    }
}

#[test]
fn an_offer_cannot_be_printed() {
    trait Printable<Marker> {
        fn check() {}
    }
    impl<T> Printable<()> for T {}
    impl<T: std::fmt::Debug> Printable<u8> for T {}
    <Offer as Printable<_>>::check();
}

#[tokio::test]
async fn a_stick_with_two_pins_pairs_with_either_orchestrator_and_then_only_that_one() {
    let (old, new) = (identity(), identity());
    for (first, second) in [(&old, &new), (&new, &old)] {
        let endpoint = BoxPairing::new(
            identity(),
            SETUP,
            &StickToken::new(TOKEN),
            vec![old.fingerprint(), new.fingerprint()],
            [0; 32],
        )
        .unwrap();
        let (paired, accepted) = pair_with(&identity(), &endpoint).await;
        assert!(paired.is_err() && accepted.is_err());
        let (paired, accepted) = pair_with(first, &endpoint).await;
        paired.unwrap();
        assert_eq!(accepted.unwrap().pin().peer, first.fingerprint());
        let (paired, accepted) = pair_with(second, &endpoint).await;
        assert!(paired.is_err() && accepted.is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_peer_is_dropped_at_the_deadline() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    let (_silent, right) = duplex(4096);
    let started = tokio::time::Instant::now();
    assert!(matches!(
        endpoint.accept(right).await,
        Err(PairingError::Timeout)
    ));
    assert_eq!(started.elapsed(), HANDSHAKE_TIMEOUT);
    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    paired.unwrap();
    accepted.unwrap();
}

#[tokio::test]
async fn a_fifth_connection_is_refused_until_one_of_the_four_ends() {
    let orchestrator = identity();
    let endpoint = Arc::new(stick_box(&orchestrator));
    let mut held = Vec::new();
    for _ in 0..MAX_CONNECTIONS {
        let (silent, right) = duplex(4096);
        let endpoint = endpoint.clone();
        let accepting = tokio::spawn(async move { endpoint.accept(right).await.is_ok() });
        held.push((silent, accepting));
    }
    while endpoint.connections.available_permits() > 0 {
        tokio::task::yield_now().await;
    }
    let (_silent, right) = duplex(4096);
    assert!(matches!(
        endpoint.accept(right).await,
        Err(PairingError::Busy)
    ));
    let (silent, ended) = held.pop().unwrap();
    drop(silent);
    assert!(!ended.await.unwrap());
    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    paired.unwrap();
    accepted.unwrap();
}

#[tokio::test]
async fn a_malformed_or_cut_off_handshake_pairs_nothing_and_blocks_nothing() {
    let orchestrator = identity();
    let endpoint = stick_box(&orchestrator);
    for sent in [
        b"".as_slice(),
        b"GET / HTTP/1.1\r\n\r\n",
        &[0x16, 3, 1, 2, 0, 1, 0, 1, 0xfc, 3, 3],
        &[0x17, 3, 3, 0, 1, 0],
        &[0xff; 512],
    ] {
        let (mut left, right) = duplex(4096);
        let peer = async {
            let _ = left.write_all(sent).await;
            let _ = left.shutdown().await;
            let mut received = Vec::new();
            let _ = left.read_to_end(&mut received).await;
            received
        };
        let (received, accepted) = tokio::join!(peer, endpoint.accept(right));
        assert!(accepted.is_err());
        assert!(!received.windows(TOKEN.len()).any(|window| window == TOKEN));
        assert!(endpoint.paired.lock().await.is_none());
    }
    let (paired, accepted) = pair_with(&orchestrator, &endpoint).await;
    paired.unwrap();
    accepted.unwrap();
}

#[test]
fn fixed_pre_pair_inputs_survive_mutation() {
    for first in 0..=255 {
        for second in 0..=255 {
            assert_eq!(
                parse_request([first, second]).is_ok(),
                first == VERSION && (second == PAIR || second == RESUME)
            );
        }
    }
    let mut valid = [7; OFFER_BYTES];
    valid[..SETUP_ID_BYTES].copy_from_slice(SETUP.as_bytes());
    let offer = parse_offer(&valid, [1; 32]).unwrap();
    assert_eq!(offer.setup_id, SETUP);
    assert_eq!(offer.token_digest, StickToken::new([7; 32]).digest());
    for position in 0..OFFER_BYTES {
        for value in 0..=255u8 {
            let mut bytes = valid;
            bytes[position] = value;
            let accepted =
                position >= SETUP_ID_BYTES || matches!(value, b'a'..=b'z' | b'0'..=b'9' | b'_');
            assert_eq!(parse_offer(&bytes, [1; 32]).is_ok(), accepted);
        }
    }
}

#[test]
fn resume_rejects_idle_and_future_pins() {
    let stored = |idle| ResumePin::from_stored([7; 32], idle);
    assert!(check_idle(stored(Duration::ZERO)).is_ok());
    assert!(check_idle(stored(RESUME_IDLE - Duration::from_secs(60))).is_ok());
    assert!(check_idle(stored(RESUME_IDLE)).is_err());
    assert!(check_idle(stored(Duration::MAX)).is_err());
    let mut future = stored(Duration::ZERO);
    future.observed = future
        .observed
        .map(|tick| tick.shifted(RESUME_IDLE.as_millis() as i64));
    assert!(check_idle(future).is_err());
    let mut no_clock = stored(Duration::ZERO);
    no_clock.observed = None;
    assert!(check_idle(no_clock).is_err());
}
