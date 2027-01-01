#[cfg(unix)]
use cairn_core::projects::subprocess::testing::output_within;
use cairn_core::projects::subprocess::testing::run_group_within;
use cairn_core::projects::subprocess::{classify_gh, GhError, Outcome};
use std::process::Command;
#[cfg(unix)]
use std::process::Stdio;
use std::time::Duration;

fn failed(code: i32, stdout: &str, stderr: &str) -> Outcome {
    Outcome::Failed {
        code: Some(code),
        stdout: stdout.as_bytes().to_vec(),
        stderr: stderr.as_bytes().to_vec(),
    }
}

#[test]
fn gh_failures_are_told_apart() {
    assert_eq!(
        classify_gh(failed(
            4,
            "",
            "To get started with GitHub CLI, please run:  gh auth login"
        )),
        Err(GhError::SignedOut)
    );
    assert_eq!(
        classify_gh(failed(
            1,
            "",
            "GraphQL: Could not resolve to a Repository with the name 'o/r'. (repository)"
        )),
        Err(GhError::NotFound)
    );
    assert_eq!(
        classify_gh(failed(
            1,
            r#"{"message":"Not Found","status":"404"}"#,
            "gh: Not Found (HTTP 404)"
        )),
        Err(GhError::NotFound)
    );
    assert_eq!(
        classify_gh(failed(1, "", "\n  boom\nmore")),
        Err(GhError::Failed("boom".into()))
    );
    assert_eq!(classify_gh(Outcome::TimedOut), Err(GhError::TimedOut));
    assert_eq!(classify_gh(Outcome::Unavailable), Err(GhError::Unavailable));
}

#[cfg(unix)]
#[tokio::test]
async fn deadline_kills_and_reaps_a_hanging_child() {
    let temp = tempfile::tempdir().unwrap();
    let pid_file = temp.path().join("pid");
    let mut command = Command::new("sh");
    command.args([
        "-c",
        &format!("echo $$ > '{}'; exec sleep 60", pid_file.display()),
    ]);
    let started = std::time::Instant::now();
    assert_eq!(output_within(command, Duration::from_secs(2)).await, None);
    assert!(started.elapsed() < Duration::from_secs(10));
    let pid = std::fs::read_to_string(&pid_file).unwrap();
    let alive = Command::new("kill")
        .args(["-0", pid.trim()])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success();
    assert!(!alive, "child {} survived or was left unreaped", pid.trim());
}

#[cfg(windows)]
#[tokio::test]
async fn a_job_deadline_ends_every_descendant() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("written");
    let writer = temp.path().join("writer.cmd");
    std::fs::write(
        &writer,
        "@echo off\r\n:loop\r\necho x>>\"%~1\"\r\nping -n 1 127.0.0.1 >nul\r\ngoto loop\r\n",
    )
    .unwrap();
    let main = temp.path().join("main.cmd");
    std::fs::write(
        &main,
        "@echo off\r\nstart \"\" /B cmd /C \"%~dp0writer.cmd\" \"%~1\"\r\nping -n 60 127.0.0.1 >nul\r\n",
    )
    .unwrap();
    let mut command = Command::new("cmd");
    command.arg("/C").arg(&main).arg(&target);
    assert!(matches!(
        run_group_within(command, Duration::from_secs(3)).await,
        Outcome::TimedOut
    ));
    let settled = std::fs::read(&target).unwrap_or_default();
    assert!(!settled.is_empty(), "the writer never started");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        std::fs::read(&target).unwrap_or_default(),
        settled,
        "a descendant kept writing after the job was ended"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_group_deadline_ends_every_descendant() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("written");
    let mut command = Command::new("sh");
    command.args([
        "-c",
        &format!(
            "(while true; do date >> '{}'; sleep 0.05; done) & exec sleep 60",
            target.display()
        ),
    ]);
    assert!(matches!(
        run_group_within(command, Duration::from_secs(1)).await,
        Outcome::TimedOut
    ));
    let settled = std::fs::read(&target).unwrap_or_default();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        std::fs::read(&target).unwrap_or_default(),
        settled,
        "a descendant kept writing after the group was ended"
    );
}
