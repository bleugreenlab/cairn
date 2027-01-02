use std::process::Stdio;

use cairn_box_setup::{pair, resume, BoxPairing, Identity, PairingError, StickToken};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;

const SETUP: &str = "bxs_0123456789abcdef0123456789abcdef";
const ENDPOINT_MARKER: &str = "CAIRN_BOX_SETUP_ENDPOINT ";

fn generated() -> (Vec<u8>, Vec<u8>) {
    let keys = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
    (keys.cert.der().to_vec(), keys.signing_key.serialize_der())
}

fn identity((certificate, key): (Vec<u8>, Vec<u8>)) -> Identity {
    Identity::new(
        CertificateDer::from(certificate),
        PrivatePkcs8KeyDer::from(key).into(),
    )
}

#[test]
fn endpoint() {
    let Ok(pin) = std::env::var("CAIRN_BOX_SETUP_TEST_PIN") else {
        return;
    };
    let pin: [u8; 32] = hex::decode(pin).unwrap().try_into().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token = StickToken::generate().unwrap();
        let endpoint =
            BoxPairing::new(identity(generated()), SETUP, &token, vec![pin], [0; 32]).unwrap();
        // WHY: This executable and its stdout pipe are a test-only fixture; a real token only ever travels on a stick.
        let port = listener.local_addr().unwrap().port();
        println!("{ENDPOINT_MARKER}{port} {}", hex::encode(token.as_bytes()));
        std::io::Write::flush(&mut std::io::stdout()).unwrap();
        let connection = async || endpoint.accept(listener.accept().await.unwrap().0).await;
        assert!(connection().await.is_err());
        connection()
            .await
            .unwrap()
            .write_all(b"paired")
            .await
            .unwrap();
        connection()
            .await
            .unwrap()
            .write_all(b"resume")
            .await
            .unwrap();
    });
}

#[tokio::test]
async fn a_separate_process_pairs_and_resumes_only_with_its_pinned_orchestrator() {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let key = identity(generated());
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "endpoint", "--nocapture"])
            .env("CAIRN_BOX_SETUP_TEST_PIN", hex::encode(key.fingerprint()))
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(process.stdout.take().unwrap());
        // WHY: under --nocapture libtest can print `test <name> ... ` without a
        // newline before the test body runs, so the marker may sit mid-line.
        let (port, token) = loop {
            let mut line = String::new();
            assert_ne!(
                output.read_line(&mut line).await.unwrap(),
                0,
                "endpoint exited before announcing itself"
            );
            if let Some((_, frame)) = line.split_once(ENDPOINT_MARKER) {
                let (port, token) = frame.trim_end().split_once(' ').unwrap();
                let token: [u8; 32] = hex::decode(token).unwrap().try_into().unwrap();
                break (port.parse::<u16>().unwrap(), token);
            }
        };
        let expected = StickToken::new(token).digest();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_address = listener.local_addr().unwrap();
        let relay = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut client, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut server = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                });
            }
        });
        let admit = |offer: cairn_box_setup::Offer| async move {
            if offer.token_digest == expected && offer.setup_id == SETUP {
                Ok(())
            } else {
                Err(PairingError::Refused)
            }
        };
        let socket = || TcpStream::connect(relay_address);
        assert!(pair(socket().await.unwrap(), &identity(generated()), admit)
            .await
            .is_err());
        let (mut paired, ()) = pair(socket().await.unwrap(), &key, admit).await.unwrap();
        let pin = paired.pin();
        let mut payload = [0; 6];
        paired.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload, b"paired");
        let mut resumed = resume(socket().await.unwrap(), &key, pin).await.unwrap();
        assert_eq!(resumed.pin().peer, pin.peer);
        resumed.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload, b"resume");
        relay.await.unwrap();
        assert!(process.wait().await.unwrap().success());
    })
    .await
    .expect("pairing integration test timed out");
}
