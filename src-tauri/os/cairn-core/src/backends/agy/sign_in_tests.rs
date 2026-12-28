use super::*;
use std::os::unix::fs::PermissionsExt;

const CLI: &str = r#"#!/bin/sh
[ "$*" = 'login --no-browser' ] || exit 11
[ "$HOME" = "$PWD" ] || exit 12
printf 'Open this URL in a browser to sign in with Google:\n\n  https://accounts.google.com/o/oauth2/auth?state=%s\n\n' "$(basename "$HOME")"
printf 'Paste the authorization code (or full callback URL) and press Enter: '
IFS= read -r code || exit 13
[ "$code" = good ] || { echo 'Error: token exchange failed' >&2; exit 1; }
printf '%s' "${AGY_CLI_FORCE_FILE_TOKEN_STORAGE:-unset}" > "$HOME/saved"
echo 'Signed in as owner@example.test (Google AI Ultra).'
"#;

struct Attempt {
    home: std::path::PathBuf,
    link: tokio::sync::watch::Receiver<Option<String>>,
    code: tokio::sync::mpsc::Sender<String>,
    running: tokio::task::JoinHandle<Result<std::process::Output, LoginError>>,
}

fn attempt(root: &std::path::Path, name: &str) -> Attempt {
    let program = root.join("agy");
    if !program.exists() {
        std::fs::write(&program, CLI).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let home = root.join(name);
    std::fs::create_dir(&home).unwrap();
    std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700)).unwrap();
    let home = home.canonicalize().unwrap();
    let (link, shown) = tokio::sync::watch::channel(None);
    let (code, entered) = tokio::sync::mpsc::channel(1);
    let running = {
        let home = home.clone();
        cairn_common::task::spawn(async move {
            let prompt = SignInPrompt {
                link,
                code: tokio::sync::Mutex::new(entered),
            };
            sign_in_with_code(program.to_str().unwrap(), &home, &prompt).await
        })
    };
    Attempt {
        home,
        link: shown,
        code,
        running,
    }
}

#[tokio::test]
async fn two_homes_sign_in_by_link_and_code_and_keep_private_files() {
    let root = tempfile::tempdir().unwrap();
    let mut attempts = [attempt(root.path(), "one"), attempt(root.path(), "two")];
    for (attempt, name) in attempts.iter_mut().zip(["one", "two"]) {
        let shown = attempt
            .link
            .wait_for(Option::is_some)
            .await
            .unwrap()
            .clone();
        assert_eq!(
            shown.unwrap(),
            format!("https://accounts.google.com/o/oauth2/auth?state={name}")
        );
    }
    let [one, two] = attempts;
    one.code.send("good".into()).await.unwrap();
    two.code.send("bad".into()).await.unwrap();
    let Ok(Ok(output)) = one.running.await else {
        panic!("the first home signs in");
    };
    let (email, _) = cairn_models::session::agy::launch::login_identity(
        output.status.success(),
        &String::from_utf8_lossy(&output.stdout),
    )
    .unwrap();
    assert_eq!(email, "owner@example.test");
    assert!(matches!(
        two.running.await,
        Ok(Err(LoginError::CodeRefused))
    ));
    assert!(!two.home.join("saved").exists());

    let saved = one.home.join("saved");
    #[cfg(target_os = "linux")]
    {
        assert_eq!(std::fs::read_to_string(&saved).unwrap(), "true");
        require_private_files(&one.home).unwrap();
    }
    std::fs::set_permissions(&saved, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(require_private_files(&one.home)
        .unwrap_err()
        .contains("saved"));
}
