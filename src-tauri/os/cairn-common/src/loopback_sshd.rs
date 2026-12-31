use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::installation_move::SshDestination;

const SSHD: &str = "/usr/sbin/sshd";

pub struct LoopbackSshd {
    dir: tempfile::TempDir,
    port: u16,
    user: String,
    server: Option<Child>,
}

fn run(program: &str, args: &[&str]) -> Option<String> {
    let output = Command::new(program).args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn make_key(path: &Path) -> Option<()> {
    let _ = std::fs::remove_file(path);
    run(
        "ssh-keygen",
        &["-q", "-t", "ed25519", "-N", "", "-f", path.to_str()?],
    )
    .map(drop)
}

fn preload(dir: &Path) -> PathBuf {
    dir.join("no-selinux.so")
}

// WHY: on an SELinux machine an sshd that did not come from the system's own service looks for a login
// context it is not given, and ends the session. This changes the answer for this one process only.
fn ignore_selinux(dir: &Path) -> Option<()> {
    let source = dir.join("no-selinux.c");
    std::fs::write(&source, "int is_selinux_enabled(void) { return 0; }\n").ok()?;
    let library = preload(dir);
    run(
        "cc",
        &[
            "-shared",
            "-fPIC",
            "-o",
            library.to_str()?,
            source.to_str()?,
        ],
    )
    .map(drop)
}

impl LoopbackSshd {
    // WHY: `None` is recorded as a skip. An sshd cannot confine itself inside a macOS fence, so this
    // logs in to find out.
    pub fn start_or_skip(test: &str) -> Option<Self> {
        let started = Self::try_start(false).or_else(|| {
            cfg!(target_os = "linux")
                .then(|| Self::try_start(true))
                .flatten()
        });
        if started.is_none() {
            eprintln!("skipping {test}: an sshd started here does not serve a session");
            crate::skip_ledger::record_skip(test, "loopback-sshd-unavailable");
        }
        started
    }

    fn try_start(without_selinux: bool) -> Option<Self> {
        let dir = tempfile::Builder::new().prefix("sd").tempdir().ok()?;
        if without_selinux {
            ignore_selinux(dir.path())?;
        }
        let port = TcpListener::bind("127.0.0.1:0")
            .ok()?
            .local_addr()
            .ok()?
            .port();
        let at = |name: &str| dir.path().join(name).to_string_lossy().into_owned();
        make_key(&dir.path().join("host"))?;
        make_key(&dir.path().join("client"))?;
        std::fs::copy(at("client.pub"), at("authorized")).ok()?;
        let config = format!(
            "Port {port}\nListenAddress 127.0.0.1\nHostKey {}\nPidFile none\nUsePAM no\nStrictModes no\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nAuthorizedKeysFile {}\nSubsystem sftp internal-sftp\n",
            at("host"),
            at("authorized"),
        );
        std::fs::write(at("sshd_config"), config).ok()?;
        std::fs::write(
            at("ssh_config"),
            format!(
                "IdentityFile {}\nIdentitiesOnly yes\nUserKnownHostsFile {}\nGlobalKnownHostsFile /dev/null\n",
                at("client"),
                at("known_hosts"),
            ),
        )
        .ok()?;
        let mut server = Self {
            user: run("id", &["-un"])?,
            dir,
            port,
            server: None,
        };
        server.serve();
        let served = Command::new("ssh")
            .arg("-F")
            .arg(server.client_config())
            .args(["-p", &port.to_string()])
            .args(["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no"])
            .args(["-o", "UserKnownHostsFile=/dev/null"])
            .args([&format!("{}@127.0.0.1", server.user), "true"])
            .stdin(Stdio::null())
            .output()
            .ok()?;
        if !served.status.success() {
            return None;
        }
        server.restart();
        Some(server)
    }

    fn serve(&mut self) {
        let log = std::fs::File::create(self.log_path()).unwrap();
        let mut command = Command::new(SSHD);
        let preload = preload(self.dir.path());
        if preload.exists() {
            command.env("LD_PRELOAD", preload);
        }
        self.server = command
            .args(["-D", "-e", "-f"])
            .arg(self.dir.path().join("sshd_config"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .ok();
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.server.is_some()
            && !self.log().contains("Server listening")
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn stop(&mut self) {
        self.drop_connections();
        if let Some(mut server) = self.server.take() {
            let _ = server.kill();
            let _ = server.wait();
        }
    }

    pub fn give_sessions(&mut self, environment: &[(&str, &str)]) {
        let set: Vec<String> = environment
            .iter()
            .map(|(name, value)| format!("\"{name}={value}\""))
            .collect();
        let path = self.dir.path().join("sshd_config");
        let mut config = std::fs::read_to_string(&path).unwrap();
        config.push_str(&format!("SetEnv {}\n", set.join(" ")));
        std::fs::write(path, config).unwrap();
        self.restart();
    }

    pub fn pid(&self) -> u32 {
        self.server.as_ref().map_or(0, Child::id)
    }

    pub fn restart(&mut self) {
        self.stop();
        self.serve();
    }

    pub fn change_host_key(&mut self) {
        self.stop();
        make_key(&self.dir.path().join("host")).unwrap();
        self.serve();
    }

    // WHY: each connection has its own sshd process, which outlives the listener. Some builds split it
    // in two, and the inner one goes on serving the session when only the outer one is killed.
    pub fn drop_connections(&self) {
        for pid in self.connection_pids() {
            // SAFETY: kill() has no memory preconditions.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }

    fn connection_pids(&self) -> Vec<i32> {
        let Some(server) = &self.server else {
            return Vec::new();
        };
        let children = |pid: i32| -> Vec<i32> {
            run("pgrep", &["-P", &pid.to_string()])
                .unwrap_or_default()
                .lines()
                .filter_map(|pid| pid.trim().parse().ok())
                .collect()
        };
        children(server.id() as i32)
            .into_iter()
            .flat_map(|outer| {
                let mut session = children(outer);
                session.push(outer);
                session
            })
            .collect()
    }

    pub fn logins(&self) -> usize {
        self.log().matches("Accepted publickey").count()
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(self.log_path()).unwrap_or_default()
    }

    fn log_path(&self) -> PathBuf {
        self.dir.path().join("log")
    }

    pub fn client_config(&self) -> PathBuf {
        self.dir.path().join("ssh_config")
    }

    pub fn client_known_hosts(&self) -> PathBuf {
        self.dir.path().join("known_hosts")
    }

    pub fn known_host(&self) -> String {
        let key = std::fs::read_to_string(self.dir.path().join("host.pub")).unwrap();
        format!("[127.0.0.1]:{} {key}", self.port)
    }

    pub fn fingerprint(&self) -> String {
        let key = self.dir.path().join("host.pub");
        run("ssh-keygen", &["-lf", key.to_str().unwrap()])
            .and_then(|line| line.split_whitespace().nth(1).map(str::to_string))
            .unwrap()
    }

    pub fn destination(&self) -> SshDestination {
        SshDestination {
            target: format!("{}@127.0.0.1", self.user),
            port: Some(self.port),
        }
    }
}

impl Drop for LoopbackSshd {
    fn drop(&mut self) {
        self.stop();
    }
}
