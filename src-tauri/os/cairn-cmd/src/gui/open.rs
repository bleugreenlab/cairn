use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_gui_client::{
    ActiveBundle, Bootstrap, BundleCache, DeviceStore, Error, GuiClient, TailnetTcp,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

use super::bridge::{
    remove_stale_open_files, state_for, Bridge, Config, Dead, Device, LinkState, Upstream, CODE_TTL,
};
use super::OpenArgs;

const IDLE_EXIT: Duration = Duration::from_secs(10 * 60);
const MAINTENANCE: Duration = Duration::from_secs(60 * 60);
const TICK: Duration = Duration::from_secs(30);
const LOCK_FILE: &str = "bridge.lock";
const SOCKET_FILE: &str = "bridge.sock";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const BROWSERS: [&str; 3] = ["chromium", "chromium-browser", "google-chrome"];

pub(super) async fn run(args: OpenArgs) -> i32 {
    match open(args).await {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("cairn gui open: {error}");
            1
        }
    }
}

fn default_root() -> Result<PathBuf, String> {
    let home = std::env::var_os("HOME")
        .filter(|home| !home.is_empty())
        .ok_or("HOME is not set")?;
    Ok(PathBuf::from(home).join(".local/share/cairn-gui"))
}

fn private_dir(path: &Path) -> Result<(), String> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .and_then(|()| std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)))
        .map_err(|error| format!("{}: {error}", path.display()))
}

async fn open(args: OpenArgs) -> Result<(), String> {
    let root = match args.root {
        Some(root) => root,
        None => default_root()?,
    };
    private_dir(&root)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(root.join(LOCK_FILE))
        .map_err(|error| format!("{}: {error}", LOCK_FILE))?;
    match lock.try_lock() {
        Ok(()) => serve(root, lock).await,
        Err(TryLockError::WouldBlock) => {
            let url = ask_running(&root).await?;
            launch(&root, &url);
            Ok(())
        }
        Err(TryLockError::Error(error)) => Err(error.to_string()),
    }
}

async fn ask_running(root: &Path) -> Result<String, String> {
    let socket = root.join(SOCKET_FILE);
    let mut last = String::from("the running bridge has no socket");
    for _ in 0..50 {
        match UnixStream::connect(&socket).await {
            Ok(stream) => {
                let (read, mut write) = stream.into_split();
                write
                    .write_all(b"open\n")
                    .await
                    .map_err(|error| error.to_string())?;
                let mut line = String::new();
                tokio::time::timeout(REQUEST_TIMEOUT, BufReader::new(read).read_line(&mut line))
                    .await
                    .map_err(|_| "the running bridge did not answer".to_string())?
                    .map_err(|error| error.to_string())?;
                let line = line.trim();
                return if line.starts_with("file://") {
                    Ok(line.to_owned())
                } else {
                    Err("the running bridge refused to open another window".into())
                };
            }
            Err(error) => last = error.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(format!(
        "another bridge holds the lock but is not answering: {last}"
    ))
}

fn file_url(path: &Path) -> Result<String, String> {
    url::Url::from_file_path(path)
        .map(|url| url.to_string())
        .map_err(|()| format!("{} is not an absolute path", path.display()))
}

fn on_path(name: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|dir| {
            std::fs::metadata(dir.join(name))
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
    })
}

pub(super) fn launch_command(
    url: &str,
    root: &Path,
    available: &dyn Fn(&str) -> bool,
) -> Option<(String, Vec<String>)> {
    if let Some(browser) = BROWSERS.iter().find(|name| available(name)) {
        return Some((
            (*browser).to_owned(),
            vec![
                format!("--app={url}"),
                format!("--user-data-dir={}", root.join("browser").display()),
            ],
        ));
    }
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else {
        "xdg-open"
    };
    available(opener).then(|| (opener.to_owned(), vec![url.to_owned()]))
}

fn launch(root: &Path, url: &str) {
    let Some((program, args)) = launch_command(url, root, &on_path) else {
        eprintln!("No browser was found. Open {url} in one.");
        return;
    };
    match cairn_common::spawn::command(&program)
        .args(&args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(mut child) => {
            tokio::task::spawn_blocking(move || {
                let _ = child.wait();
            });
        }
        Err(error) => eprintln!("Could not start {program}: {error}. Open {url} in a browser."),
    }
}

async fn maintain(client: &GuiClient, cache: &BundleCache) -> Result<ActiveBundle, Error> {
    if let Err(error) = client.rotate().await {
        if matches!(state_for(&error).0, LinkState::Revoked) {
            return Err(error);
        }
    }
    cache
        .sync(client)
        .await
        .map(|outcome| outcome.bundle().clone())
}

async fn refresh(client: &GuiClient, cache: &BundleCache, bridge: &Bridge) {
    match maintain(client, cache).await {
        Ok(bundle) => {
            bridge.set_bundle(bundle);
            bridge.connected();
        }
        Err(error) => bridge.note(&error),
    }
}

async fn answer(listener: UnixListener, bridge: Bridge) {
    while let Ok((stream, _)) = listener.accept().await {
        let bridge = bridge.clone();
        cairn_common::task::spawn(async move {
            let (read, mut write) = stream.into_split();
            let mut line = String::new();
            let asked =
                tokio::time::timeout(REQUEST_TIMEOUT, BufReader::new(read).read_line(&mut line))
                    .await;
            if !matches!(asked, Ok(Ok(_))) || line.trim() != "open" {
                return;
            }
            let reply = bridge
                .issue_open_file()
                .map_err(|error| error.to_string())
                .and_then(|path| file_url(&path));
            if let Ok(url) = reply {
                let _ = write.write_all(format!("{url}\n").as_bytes()).await;
            }
        });
    }
}

async fn current_bundle(
    cache: &BundleCache,
    client: Option<&GuiClient>,
    bootstrap: &Bootstrap,
) -> (Option<ActiveBundle>, LinkState, Option<String>) {
    if cache.current().ok().flatten().is_none() {
        if let Err(error) = cache.adopt(&bootstrap.bundle).await {
            eprintln!("cairn gui open: the installed bundle is unusable: {error}");
        }
    }
    let outcome = match client {
        Some(client) => maintain(client, cache).await,
        None => Err(Error::DeviceKeyChanged),
    };
    match outcome {
        Ok(bundle) => (Some(bundle), LinkState::Connected, None),
        Err(error) => {
            let (state, reason) = state_for(&error);
            (cache.current().ok().flatten(), state, Some(reason))
        }
    }
}

async fn serve(root: PathBuf, _lock: File) -> Result<(), String> {
    remove_stale_open_files(&root);
    let bootstrap = Bootstrap::load(&root.join("bootstrap.json"))
        .map_err(|error| format!("bootstrap.json: {error}"))?;
    let store = DeviceStore::new(root.join("device"));
    let device_state = store
        .load()
        .map_err(|error| format!("device state: {error}"))?
        .ok_or("this device is not enrolled")?;
    let cache = BundleCache::new(root.join("bundles"));
    let client = match GuiClient::open(Arc::new(TailnetTcp), bootstrap.runner(), store).await {
        Ok(client) => Some(Arc::new(client)),
        Err(Error::DeviceKeyChanged) => None,
        Err(error) => return Err(error.to_string()),
    };
    let (bundle, state, reason) = current_bundle(&cache, client.as_deref(), &bootstrap).await;
    if bundle.is_none() {
        return Err("no GUI bundle is installed and the runner cannot supply one".into());
    }
    let upstream: Arc<dyn Upstream> = match &client {
        Some(client) => client.clone(),
        None => Arc::new(Dead),
    };
    let (bridge, listener) = Bridge::bind(Config {
        upstream,
        device: Device {
            display_name: bootstrap.display_name.clone(),
            enrollment_id: device_state.enrollment_id,
            key_backing: device_state.key_backing.as_str().to_owned(),
        },
        bundle,
        state: (state, reason),
        root: root.clone(),
        code_ttl: CODE_TTL,
    })
    .await
    .map_err(|error| format!("could not bind the loopback bridge: {error}"))?;

    let socket = root.join(SOCKET_FILE);
    let _ = std::fs::remove_file(&socket);
    let unix =
        UnixListener::bind(&socket).map_err(|error| format!("{}: {error}", socket.display()))?;
    let _ = std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600));
    let responder = cairn_common::task::spawn(answer(unix, bridge.clone()));
    let mut server = cairn_common::task::spawn(bridge.clone().serve(listener));

    let first = bridge
        .issue_open_file()
        .map_err(|error| error.to_string())
        .and_then(|path| file_url(&path))?;
    launch(&root, &first);

    let mut tick = tokio::time::interval(TICK);
    let mut maintained = Instant::now();
    let outcome = loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break Ok(()),
            served = &mut server => {
                break match served {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => Err(error.to_string()),
                    Err(error) => Err(error.to_string()),
                };
            }
            _ = tick.tick() => {
                bridge.sweep();
                if bridge.idle_for() >= IDLE_EXIT {
                    break Ok(());
                }
                if maintained.elapsed() >= MAINTENANCE {
                    maintained = Instant::now();
                    if let Some(client) = &client {
                        refresh(client, &cache, &bridge).await;
                    }
                }
            }
        }
    };
    responder.abort();
    server.abort();
    let _ = std::fs::remove_file(&socket);
    remove_stale_open_files(&root);
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chromium_app_window_is_preferred_and_the_launcher_never_carries_the_code() {
        let root = Path::new("/home/u/.local/share/cairn-gui");
        let url = "file:///home/u/.local/share/cairn-gui/open-abc.html";
        let code = "SECRETCODE";
        let both = |name: &str| matches!(name, "chromium-browser" | "xdg-open");
        let (program, args) = launch_command(url, root, &both).unwrap();
        assert_eq!(program, "chromium-browser");
        assert_eq!(
            args,
            [
                format!("--app={url}"),
                "--user-data-dir=/home/u/.local/share/cairn-gui/browser".to_owned()
            ]
        );
        let opener_name = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        let opener = |name: &str| name == opener_name;
        let (program, args) = launch_command(url, root, &opener).unwrap();
        assert_eq!(
            (program.as_str(), args.clone()),
            (opener_name, vec![url.to_owned()])
        );
        assert!(launch_command(url, root, &|_| false).is_none());
        for argument in &args {
            assert!(!argument.contains(code));
        }
    }
}
