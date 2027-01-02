use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine};
use tokio::io::AsyncWriteExt;
use tokio::process::Child;

use crate::installation_move::SshDestination;
use crate::ssh_provision::{posix_quote, ssh_option_args, HostKeyPolicy};

const OPEN_LIMIT: Duration = Duration::from_secs(60);
const OPEN_POLL: Duration = Duration::from_millis(50);
const LOST: i32 = 255;

// WHY: this program is what checks the host key, so an agent's folder on PATH must not supply it.
#[cfg(target_os = "macos")]
const SSH: &str = "/usr/bin/ssh";
#[cfg(not(target_os = "macos"))]
const SSH: &str = "ssh";
#[cfg(target_os = "macos")]
const SFTP: &str = "/usr/bin/sftp";
#[cfg(not(target_os = "macos"))]
const SFTP: &str = "sftp";

const ORCH: &str = r#""${XDG_DATA_HOME:-$HOME/.local/share}/cairn/orch/current/cairn-orch""#;

#[derive(Clone, Copy, Debug)]
pub enum HostCheck<'a> {
    Signed(&'a [String]),
    KnownHosts,
}

// WHY: one login for every step. The master holds the only connection, and a session cannot open
// another, so nothing is ever sent to a host whose key was not checked here.
pub struct Connection {
    destination: SshDestination,
    config: Option<PathBuf>,
    dir: tempfile::TempDir,
    _master: Child,
}

fn options(values: &[&str]) -> Vec<String> {
    values
        .iter()
        .flat_map(|value| ["-o".to_string(), (*value).to_string()])
        .collect()
}

fn is_fingerprint(text: &str) -> bool {
    text.strip_prefix("SHA256:").is_some_and(|digest| {
        STANDARD_NO_PAD
            .decode(digest)
            .is_ok_and(|bytes| bytes.len() == 32)
    })
}

fn host_check(check: HostCheck<'_>) -> Result<Vec<String>, String> {
    let mut args = options(&[
        "NoHostAuthenticationForLocalhost=no",
        // WHY: only Apple's ssh has this exemption, and the user's settings can turn it on. Any other ssh
        // would refuse the unknown name, so it is told to ignore it first.
        "IgnoreUnknown=NoHostAuthenticationForProxyCommand",
        "NoHostAuthenticationForProxyCommand=no",
        "VerifyHostKeyDNS=no",
        "UpdateHostKeys=no",
    ]);
    if let HostCheck::Signed(fingerprints) = check {
        // WHY: these go into a shell pattern, so anything but a plain digest is refused.
        if fingerprints.is_empty() || !fingerprints.iter().all(|key| is_fingerprint(key)) {
            return Err("The approval does not name the other machine's SSH keys".into());
        }
        args.extend(options(&[
            "UserKnownHostsFile=/dev/null",
            "GlobalKnownHostsFile=/dev/null",
            "HostKeyAlgorithms=-*cert*",
            &format!(
                "KnownHostsCommand=/bin/sh -c \"case $1 in {}) echo $2 $3 $4;; esac\" sh %f %H %t %K",
                fingerprints.join("|")
            ),
        ]));
    }
    Ok(args)
}

fn last_line(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("it gave no reason")
        .to_string()
}

impl Connection {
    pub async fn open(destination: &SshDestination, check: HostCheck<'_>) -> Result<Self, String> {
        Self::open_with(destination, check, None).await
    }

    // WHY: `config` replaces the user's SSH settings, for a caller that must not read them.
    pub async fn open_with(
        destination: &SshDestination,
        check: HostCheck<'_>,
        config: Option<&Path>,
    ) -> Result<Self, String> {
        destination.check()?;
        let checks = host_check(check)?;
        let dir = tempfile::Builder::new()
            .prefix("ssh")
            .tempdir()
            .map_err(|error| format!("SSH could not be started: {error}"))?;
        let log = dir.path().join("log");
        let stderr = std::fs::File::create(&log)
            .map_err(|error| format!("SSH could not be started: {error}"))?;
        let mut command = in_folder(SSH, dir.path());
        command
            .args(shared(destination, config))
            .args(checks)
            .args(options(&["ControlMaster=yes"]))
            .args(["-N", "--", &destination.target])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true);
        let mut master = command
            .spawn()
            .map_err(|error| format!("SSH could not be started: {error}"))?;
        let socket = dir.path().join(SOCKET);
        let ready = async {
            loop {
                if socket.exists() {
                    return Ok(());
                }
                match master.try_wait() {
                    Ok(None) => tokio::time::sleep(OPEN_POLL).await,
                    Ok(Some(_)) => return Err(std::fs::read(&log).unwrap_or_default()),
                    Err(error) => return Err(error.to_string().into_bytes()),
                }
            }
        };
        match tokio::time::timeout(OPEN_LIMIT, ready).await {
            Ok(Ok(())) => {}
            Ok(Err(said)) => return Err(refusal(destination, check, &said)),
            Err(_) => {
                return Err(format!(
                    "{} did not answer over SSH in time",
                    destination.target
                ))
            }
        }
        Ok(Self {
            destination: destination.clone(),
            config: config.map(Path::to_path_buf),
            dir,
            _master: master,
        })
    }

    // WHY: `ControlMaster=no` alone would log in again once the master is gone.
    pub fn session_args(&self) -> Vec<String> {
        let mut args = shared(&self.destination, self.config.as_deref());
        args.extend(options(&[
            "ControlMaster=no",
            "ProxyJump=none",
            "ProxyCommand=/usr/bin/false",
        ]));
        args
    }

    pub fn target(&self) -> &str {
        &self.destination.target
    }

    pub async fn run(
        &self,
        script: &str,
        stdin: Vec<u8>,
        limit: Duration,
    ) -> Result<Vec<u8>, String> {
        let mut command = in_folder(SSH, self.dir.path());
        command
            .args(self.session_args())
            .args(["--", self.target()])
            .arg(format!("/bin/sh -c {}", posix_quote(script)))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|error| format!("SSH could not be started: {error}"))?;
        if let Some(mut pipe) = child.stdin.take() {
            // WHY: a program that refuses early stops reading. Its own words say why, so a write that
            // fails is not the error to report.
            crate::task::spawn(async move {
                let _ = pipe.write_all(&stdin).await;
            });
        }
        let output = tokio::time::timeout(limit, child.wait_with_output())
            .await
            .map_err(|_| format!("{} took too long to answer", self.target()))?
            .map_err(|error| format!("SSH failed: {error}"))?;
        if output.status.success() {
            return Ok(output.stdout);
        }
        if output.status.code() == Some(LOST) {
            return Err(format!("The connection to {} was lost", self.target()));
        }
        Err(last_line(&output.stderr)
            .trim_start_matches("cairn-orch move: ")
            .to_string())
    }

    // WHY: a session without a login has no XDG_RUNTIME_DIR, and `systemctl --user` needs it.
    pub async fn orch(
        &self,
        home: Option<&str>,
        args: &[&str],
        stdin: Vec<u8>,
        limit: Duration,
    ) -> Result<Vec<u8>, String> {
        let home = home.map_or_else(String::new, |home| {
            format!("export CAIRN_HOME={}; ", posix_quote(home))
        });
        let args: Vec<String> = args.iter().map(|arg| posix_quote(arg)).collect();
        let script = format!(
            "export XDG_RUNTIME_DIR=\"${{XDG_RUNTIME_DIR:-/run/user/$(id -u)}}\"; {home}exec {ORCH} {}",
            args.join(" ")
        );
        self.run(&script, stdin, limit).await
    }
}

pub struct Transfer {
    child: Child,
    log: PathBuf,
    target: String,
}

impl Connection {
    // WHY: the script holds file names only. sftp stops at the first command that fails.
    pub fn transfer(&self, script: &str) -> Result<Transfer, String> {
        let failed = |error: std::io::Error| format!("The copy could not be sent: {error}");
        let (batch, log) = (self.dir.path().join("batch"), self.dir.path().join("sftp"));
        std::fs::write(&batch, script).map_err(failed)?;
        let stderr = std::fs::File::create(&log).map_err(failed)?;
        let child = in_folder(SFTP, self.dir.path())
            .arg("-q")
            .args(self.session_args())
            .arg("-b")
            .arg(batch)
            .arg(self.target())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
            .map_err(failed)?;
        Ok(Transfer {
            child,
            log,
            target: self.target().to_string(),
        })
    }
}

impl Transfer {
    pub async fn wait(&mut self, limit: Duration) -> Option<Result<(), String>> {
        let ended = tokio::time::timeout(limit, self.child.wait()).await.ok()?;
        Some(match ended {
            Ok(status) if status.success() => Ok(()),
            Ok(status) if status.code() == Some(LOST) => {
                Err(format!("The connection to {} was lost", self.target))
            }
            Ok(_) => Err(format!(
                "The copy could not be sent: {}",
                last_line(&std::fs::read(&self.log).unwrap_or_default())
            )),
            Err(error) => Err(format!("The copy could not be sent: {error}")),
        })
    }
}

const SOCKET: &str = "s";

// WHY: a socket's path may hold only about a hundred bytes, and a temp folder's can be longer. So every
// program that uses it runs in its folder and names it from there.
fn in_folder(program: &str, dir: &Path) -> tokio::process::Command {
    let mut command = crate::spawn::tokio_command(program);
    command.current_dir(dir);
    command
}

fn shared(destination: &SshDestination, config: Option<&Path>) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(config) = config {
        args.extend(["-F".to_string(), config.to_string_lossy().into_owned()]);
    }
    if let Some(port) = destination.port {
        args.extend(options(&[&format!("Port={port}")]));
    }
    args.extend(ssh_option_args(HostKeyPolicy::Strict));
    args.extend(options(&[
        &format!("ControlPath={SOCKET}"),
        "ControlPersist=no",
        "ForkAfterAuthentication=no",
        "RemoteCommand=none",
        "RequestTTY=no",
        "PermitLocalCommand=no",
        "ClearAllForwardings=yes",
        "ForwardAgent=no",
        "ForwardX11=no",
        "Tunnel=no",
    ]));
    args
}

fn refusal(destination: &SshDestination, check: HostCheck<'_>, said: &[u8]) -> String {
    let target = &destination.target;
    if !String::from_utf8_lossy(said).contains("Host key verification failed") {
        return format!(
            "This Mac could not connect to {target} over SSH: {}",
            last_line(said)
        );
    }
    match check {
        HostCheck::Signed(_) => format!(
            "{target} did not show an SSH key that you approved for this move, so nothing was sent to it"
        ),
        HostCheck::KnownHosts => format!(
            "This Mac does not know {target}'s SSH key, or the key has changed. Connect once with `ssh {target}` in Terminal and check the key it shows, then try again"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::loopback_sshd::LoopbackSshd;

    const LIMIT: Duration = Duration::from_secs(20);

    #[test]
    fn only_plain_digests_reach_the_host_check() {
        let good = format!("SHA256:{}", STANDARD_NO_PAD.encode([7u8; 32]));
        let args = host_check(HostCheck::Signed(&[good.clone(), good.clone()])).unwrap();
        assert!(args
            .iter()
            .any(|arg| arg.contains(&format!("in {good}|{good})"))));
        for bad in [
            "",
            "SHA256:",
            "SHA256:*",
            "MD5:aa",
            &format!("{good}) echo x;; *"),
        ] {
            assert!(
                host_check(HostCheck::Signed(&[bad.into()])).is_err(),
                "{bad}"
            );
        }
        assert!(host_check(HostCheck::Signed(&[])).is_err());
    }

    #[test]
    fn no_ssh_setting_can_skip_the_host_check() {
        let good = [format!("SHA256:{}", STANDARD_NO_PAD.encode([7u8; 32]))];
        for check in [HostCheck::Signed(&good), HostCheck::KnownHosts] {
            let args = host_check(check).unwrap();
            let at = |option: &str| args.iter().position(|arg| arg == option);
            for exemption in [
                "NoHostAuthenticationForLocalhost=no",
                "NoHostAuthenticationForProxyCommand=no",
                "VerifyHostKeyDNS=no",
            ] {
                assert!(at(exemption).is_some(), "{exemption}");
            }
            assert!(
                at("IgnoreUnknown=NoHostAuthenticationForProxyCommand")
                    < at("NoHostAuthenticationForProxyCommand=no")
            );
        }
    }

    #[tokio::test]
    async fn one_login_carries_every_command_and_none_after_it_drops() {
        let Some(server) =
            LoopbackSshd::start_or_skip("one_login_carries_every_command_and_none_after_it_drops")
        else {
            return;
        };
        let config = server.client_config();
        let stranger = format!("SHA256:{}", STANDARD_NO_PAD.encode([7u8; 32]));
        let refused = Connection::open_with(
            &server.destination(),
            HostCheck::Signed(std::slice::from_ref(&stranger)),
            Some(&config),
        )
        .await
        .err()
        .unwrap();
        assert!(refused.contains("nothing was sent"), "{refused}");
        let refused =
            Connection::open_with(&server.destination(), HostCheck::KnownHosts, Some(&config))
                .await
                .err()
                .unwrap();
        assert!(refused.contains("does not know"), "{refused}");
        assert_eq!(server.logins(), 0);

        let connection = Connection::open_with(
            &server.destination(),
            HostCheck::Signed(&[stranger, server.fingerprint()]),
            Some(&config),
        )
        .await
        .unwrap();
        let sent = vec![b'x'; 1 << 20];
        assert_eq!(
            connection.run("cat", sent.clone(), LIMIT).await.unwrap(),
            sent
        );
        let failed = connection
            .run("echo \"it's no\" >&2; exit 7", Vec::new(), LIMIT)
            .await;
        assert_eq!(failed, Err("it's no".into()));
        assert_eq!(server.logins(), 1);

        server.drop_connections();
        let lost = connection
            .run("echo again", Vec::new(), LIMIT)
            .await
            .unwrap_err();
        assert!(lost.contains("was lost"), "{lost}");
        assert_eq!(server.logins(), 1);
    }
}
