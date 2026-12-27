use std::path::{Path, PathBuf};

use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use base64::Engine;
use cairn_common::link_transport::is_tunnel_address;
use cairn_common::machine::{is_machine_id, machine_id};
use cairn_common::remote_gui::{ExecutorIndicators, HostReport};
use sha2::{Digest, Sha256};

const EXECUTOR_NAMES: [&str; 2] = ["cairn-exec", "cairn-executor"];

fn command_line(program: &str, args: &[&str]) -> Option<String> {
    let output = cairn_common::spawn::command(program)
        .args(args)
        .output()
        .ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    let text = text.trim();
    (output.status.success() && !text.is_empty()).then(|| text.to_owned())
}

fn key_fingerprint(public_key: &str) -> Option<String> {
    let blob = STANDARD
        .decode(public_key.split_whitespace().nth(1)?)
        .ok()?;
    Some(format!(
        "SHA256:{}",
        STANDARD_NO_PAD.encode(Sha256::digest(blob))
    ))
}

fn host_keys(ssh: &Path) -> Vec<String> {
    let mut keys: Vec<String> = std::fs::read_dir(ssh)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("ssh_host_") && name.ends_with("_key.pub"))
        })
        .filter_map(|entry| key_fingerprint(&std::fs::read_to_string(entry.path()).ok()?))
        .collect();
    keys.sort();
    keys
}

fn homes() -> Vec<PathBuf> {
    let mut homes: Vec<PathBuf> = std::env::var_os("HOME")
        .map(PathBuf::from)
        .into_iter()
        .collect();
    homes.push("/root".into());
    for parent in ["/home", "/Users"] {
        homes.extend(
            std::fs::read_dir(parent)
                .into_iter()
                .flatten()
                .flatten()
                .map(|entry| entry.path()),
        );
    }
    homes
}

fn executor_files(homes: &[PathBuf], path: &[PathBuf]) -> ExecutorIndicators {
    let text = |path: PathBuf| path.to_string_lossy().into_owned();
    let bins = homes
        .iter()
        .map(|home| home.join(".local/bin"))
        .chain(path.iter().cloned());
    ExecutorIndicators {
        installed: bins
            .flat_map(|bin| EXECUTOR_NAMES.map(|name| bin.join(name)))
            .find(|file| file.exists())
            .map(text),
        state_dir: homes
            .iter()
            .flat_map(|home| EXECUTOR_NAMES.map(|name| home.join(format!(".{name}"))))
            .find(|dir| dir.is_dir())
            .map(text),
        running: false,
    }
}

pub fn host_report() -> Result<HostReport, String> {
    let machine_id = machine_id().filter(|id| is_machine_id(id)).ok_or(
        "this machine has no readable machine id, so its enrollment cannot be bound to it",
    )?;
    let path: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|path| std::env::split_paths(&path).collect())
        .unwrap_or_default();
    Ok(HostReport {
        machine_id,
        hostname: command_line("hostname", &[]),
        addresses: cairn_common::net::interface_ipv4_addresses()
            .into_iter()
            .map(std::net::IpAddr::from)
            .filter(|address| is_tunnel_address(*address))
            .collect(),
        host_key_fingerprints: host_keys(Path::new("/etc/ssh")),
        executor: ExecutorIndicators {
            running: EXECUTOR_NAMES
                .iter()
                .any(|name| command_line("pgrep", &["-x", name]).is_some()),
            ..executor_files(&homes(), &path)
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_keys_are_fingerprinted_as_ssh_keygen_prints_them() {
        let ssh = tempfile::tempdir().unwrap();
        std::fs::write(
            ssh.path().join("ssh_host_ed25519_key.pub"),
            "ssh-ed25519 aGVsbG8= root@tablet\n",
        )
        .unwrap();
        std::fs::write(ssh.path().join("ssh_host_ed25519_key"), "private").unwrap();
        std::fs::write(ssh.path().join("ssh_host_rsa_key.pub"), "not a key").unwrap();
        assert_eq!(
            host_keys(ssh.path()),
            ["SHA256:LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ"]
        );
        assert!(host_keys(&ssh.path().join("missing")).is_empty());
    }

    #[test]
    fn an_executor_install_and_its_state_directory_are_found_and_named() {
        let root = tempfile::tempdir().unwrap();
        let (clean, dev) = (root.path().join("clean"), root.path().join("dev"));
        std::fs::create_dir_all(&clean).unwrap();
        std::fs::create_dir_all(dev.join(".cairn-executor")).unwrap();
        let nothing = executor_files(std::slice::from_ref(&clean), &[]);
        assert_eq!(nothing, ExecutorIndicators::default());
        assert_eq!(nothing.describe(), None);

        let homes = [clean.clone(), dev.clone()];
        let found = executor_files(&homes, &[]).describe().unwrap();
        assert!(found.ends_with("dev/.cairn-executor"), "{found}");

        let bin = root.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::write(bin.join("cairn-exec"), "").unwrap();
        let found = executor_files(&homes, &[bin]).describe().unwrap();
        assert!(found.ends_with("bin/cairn-exec"), "{found}");
    }
}
