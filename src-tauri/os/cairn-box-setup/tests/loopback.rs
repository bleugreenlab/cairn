use std::process::Stdio;

use cairn_box_setup::{
    pair, resume, BootCodes, BoxPairing, ConsoleCode, Identity, PairingSecret, TypedAttempts,
    DEFAULT_CODE_LENGTH,
};
use rustls::pki_types::PrivatePkcs8KeyDer;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;

const ENDPOINT_MARKER: &str = "CAIRN_BOX_SETUP_ENDPOINT ";

fn identity() -> Identity {
    let keys = rcgen::generate_simple_self_signed(vec!["box-setup.invalid".into()]).unwrap();
    Identity::new(
        keys.cert.der().clone(),
        PrivatePkcs8KeyDer::from(keys.signing_key.serialize_der()).into(),
    )
}

#[test]
fn endpoint() {
    let Ok(bind) = std::env::var("CAIRN_BOX_SETUP_TEST_ENDPOINT") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let listener = TcpListener::bind(bind).await.unwrap();
        let endpoint = BoxPairing::code(identity(), BootCodes::new(DEFAULT_CODE_LENGTH).unwrap());
        let port = listener.local_addr().unwrap().port();
        // WHY: This executable and its stdout pipe are a test-only fixture; never route a production prompt here.
        endpoint
            .display_new_code(|code| {
                let digits = std::str::from_utf8(code.digits()).unwrap();
                println!("{ENDPOINT_MARKER}{port} {digits}");
                std::io::Write::flush(&mut std::io::stdout()).unwrap();
            })
            .await
            .unwrap();
        assert!(endpoint
            .accept(listener.accept().await.unwrap().0)
            .await
            .is_err());
        let mut paired = endpoint
            .accept(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        paired.write_all(b"paired").await.unwrap();
        let mut resumed = endpoint
            .accept(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        resumed.write_all(b"resume").await.unwrap();
    });
}

#[tokio::test]
async fn separate_process_wrong_code_then_pair_and_resume_through_opaque_relay() {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "endpoint", "--nocapture"])
            .env("CAIRN_BOX_SETUP_TEST_ENDPOINT", "127.0.0.1:0")
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(process.stdout.take().unwrap());
        // WHY: under --nocapture libtest can print `test <name> ... ` without a
        // newline before the test body runs, so the marker may sit mid-line.
        let (port, code) = loop {
            let mut line = String::new();
            assert_ne!(
                output.read_line(&mut line).await.unwrap(),
                0,
                "endpoint exited before announcing itself"
            );
            if let Some((_, frame)) = line.split_once(ENDPOINT_MARKER) {
                let (port, digits) = frame.trim_end().split_once(' ').unwrap();
                let code: [u8; DEFAULT_CODE_LENGTH as usize] =
                    digits.as_bytes().try_into().unwrap();
                break (port.parse::<u16>().unwrap(), code);
            }
        };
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

        let key = identity();
        let mut wrong = code;
        wrong[0] = if code[0] == b'0' { b'1' } else { b'0' };
        let wrong = ConsoleCode::parse(DEFAULT_CODE_LENGTH, &wrong).unwrap();
        let code = ConsoleCode::parse(DEFAULT_CODE_LENGTH, &code).unwrap();
        let mut attempts = TypedAttempts::default();
        let socket = || TcpStream::connect(relay_address);
        assert!(pair(
            socket().await.unwrap(),
            &key,
            PairingSecret::Code {
                code: &wrong,
                attempts: &mut attempts
            },
        )
        .await
        .is_err());
        let mut paired = pair(
            socket().await.unwrap(),
            &key,
            PairingSecret::Code {
                code: &code,
                attempts: &mut attempts,
            },
        )
        .await
        .unwrap();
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
