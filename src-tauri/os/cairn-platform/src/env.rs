//! Environment utilities for running CLI commands in signed/sandboxed apps.
//!
//! Signed/notarized macOS apps run with a restricted PATH that doesn't include
//! user-installed tools like claude, gh, git, npx, etc. This module provides
//! utilities to resolve the user's actual PATH and run commands with it.
//!
//! On Windows, similar issues can occur with PATH resolution in GUI apps.

use std::path::{Path, PathBuf};
use std::process::Command;

#[cfg(windows)]
use std::os::windows::process::CommandExt;

#[cfg(windows)]
pub(crate) const CREATE_NO_WINDOW: u32 = 0x08000000;

/// A PATH for finding CLI tools on this machine: common install locations, the
/// user's shell PATH, the inherited process PATH, and the standard system
/// directories.
///
/// Composed by [`cairn_common::toolchain_path`], which is where every Cairn
/// process — this host, and each executor on its own machine — gets the same
/// answer from.
pub fn get_user_path() -> &'static str {
    cairn_common::toolchain_path::user_path()
}

// ---------------------------------------------------------------------------
// Agent CLI shim: `<cairn_home>/bin/cairn` -> the bundled `cairn-cmd`.
//
// Agent-spawned shells (inline `run` commands, background + PTY terminals)
// already receive the callback env (`CAIRN_CALLBACK_URL`, `CAIRN_MCP_SECRET`,
// …), so `cairn read|write|watch` works from them the moment the binary
// resolves. Rather than depend on the best-effort user-facing installer
// (`cli_install`, desktop-only and PATH-dependent), the host owns a bin dir
// keyed off the resolved Cairn home and prepends it to every agent-facing
// spawn's PATH. Keying off `cairn_home()` makes dev instances (`~/.cairn-dev*`)
// fall out naturally: each home gets its own shim tracking its own rebuild.
// ---------------------------------------------------------------------------

/// The host-owned bin directory (`<cairn_home>/bin`) that holds the `cairn`
/// shim pointing at the bundled `cairn-cmd`. Keyed off the resolved Cairn home,
/// so a dev instance's separate `~/.cairn-dev*` home gets its own shim dir and
/// tracks its own dev rebuild automatically.
fn cairn_bin_dir() -> PathBuf {
    cairn_common::toolchain_path::cairn_bin_dir()
}

/// PATH for agent-spawned shells: the host-owned cairn bin dir (holding the
/// `cairn` shim) ahead of the resolved user PATH, so an in-run `cairn read …`
/// resolves regardless of how the user's own PATH is configured. Every
/// agent-facing spawn site (inline `run` commands, background + PTY terminals)
/// sets `PATH` to this instead of bare [`get_user_path`].
pub fn agent_shell_path() -> String {
    cairn_common::toolchain_path::agent_shell_path()
}

/// Environment variables that route a dev-instance's cargo builds into its
/// branch target dir (`~/.cairn-dev-target/branches/<key>/target`).
///
/// A host orchestrator launched by `bun dev:instance` carries BOTH: it sets
/// `CAIRN_INSTANCE=1`, and `scripts/rust-cache-env.ts` derives
/// `CARGO_TARGET_DIR` from that signal. That routing is correct for the dev
/// instance's own build (its app binary must survive worktree teardown), but it
/// must never leak into a spawned worktree command: command spawns inherit the
/// orchestrator's env wholesale, so an un-stripped child routes its cargo checks
/// into the branch's persistent dir and concurrent worktrees corrupt each other's
/// build-script `OUT_DIR` (the tree-sitter `stdlib-symbols.txt` ENOENT race —
/// CAIRN-2533). Every agent-facing spawn seam strips both keys so each worktree
/// builds into its own per-worktree `src-tauri/target`. Both are required:
/// dropping only `CARGO_TARGET_DIR` lets the child's own `rustCacheEnv`
/// re-derive the shared dir from `CAIRN_INSTANCE=1`; dropping only
/// `CAIRN_INSTANCE` leaves the directly-inherited `CARGO_TARGET_DIR` in place.
pub const DEV_INSTANCE_ROUTING_ENV: [&str; 2] = ["CAIRN_INSTANCE", "CARGO_TARGET_DIR"];

/// Maintain the bundled agent tool shims in `<cairn_home>/bin` — `cairn`
/// (→ `cairn-cmd`), `jj`, `bun`, and `uv` — so every agent-spawned shell
/// resolves all four on PATH regardless of the host service's own (possibly
/// empty) PATH. The fifth, `codex`, is not bundled: the managed Codex
/// (`cairn_models::managed::ManagedTool`) installs it
/// and maintains its shim through [`ensure_tool_shim`]. Called at startup by whichever host owns the orchestrator (the
/// runner and `cairn-server`); the desktop thin host does not maintain them.
///
/// `cairn`, `bun`, and `uv` are plain forwarders; `jj` additionally intercepts
/// `jj workspace update-stale` (see [`ensure_jj_shim_in`]). Each install is
/// best-effort — a missing bundled binary skips only its own shim. Because
/// `<cairn_home>/bin` is prepended AHEAD of the user PATH, the bundled jj/bun/uv
/// win over any system copy, which is the intended behavior.
pub fn ensure_agent_tool_shims(
    cli_binary: &str,
    jj_binary: &str,
    bun_binary: &str,
    uv_binary: &str,
) {
    let bin_dir = cairn_bin_dir();
    ensure_tool_shim(&bin_dir, "cairn", cli_binary);
    ensure_jj_shim_in(&bin_dir, jj_binary);
    ensure_tool_shim(&bin_dir, "bun", bun_binary);
    ensure_tool_shim(&bin_dir, "uv", uv_binary);
}

/// The uv package cache injected into every agent-spawned process (inline `run`
/// commands, terminals, and skill scripts). Production hosts always use the
/// Cairn-owned `<cairn_home>/uv-cache`. Test builds may supply an absolute
/// scratch path so fixtures nested inside a build-slot sandbox cannot escape the
/// outer sandbox's writable roots.
pub fn uv_cache_dir() -> PathBuf {
    let default = cairn_common::paths::cairn_home().join("uv-cache");
    #[cfg(any(test, feature = "test-utils"))]
    {
        uv_cache_dir_with_test_override(default, std::env::var_os("CAIRN_TEST_UV_CACHE_DIR"))
    }
    #[cfg(not(any(test, feature = "test-utils")))]
    default
}

#[cfg(any(test, feature = "test-utils"))]
fn uv_cache_dir_with_test_override(
    default: PathBuf,
    test_override: Option<std::ffi::OsString>,
) -> PathBuf {
    test_override
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .unwrap_or(default)
}

/// Best-effort creation of [`uv_cache_dir`] at host startup, so the sandbox
/// writable-set carve-out (which is existence-filtered) covers it and uv never
/// has to create the dir under a landlock/seatbelt rule that is not yet in
/// place. Called by the runner and `cairn-server` alongside the shim install.
pub fn ensure_uv_cache_dir() {
    let dir = uv_cache_dir();
    if let Err(e) = std::fs::create_dir_all(&dir) {
        log::warn!("uv cache dir skipped: cannot create {}: {e}", dir.display());
    }
}

/// Resolve a bundled sidecar binary by name for a shell-less host (the runner
/// daemon, `cairn-server`): prefer a sibling of the current executable (where
/// Tauri places `externalBin` sidecars and the runner/server binaries sit), then
/// a PATH lookup ([`find_binary`]), else the bare name. The bare-name tail lets a
/// tool that is neither bundled nor on PATH degrade to the caller's own
/// resolution instead of hard-failing.
pub fn resolve_sidecar(name: &str) -> String {
    resolve_sidecar_detailed(name).path
}

/// Where [`resolve_sidecar`] found a binary, and whether that was beside the
/// executable.
///
/// The PATH fallback is silent by design, which is exactly how an unrelated
/// `cairn` on a headless host once got picked up and panicked initializing a
/// display it did not have. A caller that has to *prove* resolution — the
/// runner's `status`, and the headless bootstrap that reads it — reads
/// `beside_executable` rather than trusting that a path came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidecarResolution {
    pub path: String,
    pub beside_executable: bool,
    /// False when the binary is neither beside the executable nor on PATH:
    /// `path` is then the bare name, and spawning it fails. A PATH fallback
    /// still runs something; this resolves to nothing.
    pub resolved: bool,
}

pub fn resolve_sidecar_detailed(name: &str) -> SidecarResolution {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf));
    resolve_sidecar_from(exe_dir.as_deref(), name, find_binary)
}

fn resolve_sidecar_from(
    exe_dir: Option<&Path>,
    name: &str,
    path_lookup: impl Fn(&str) -> Result<String, String>,
) -> SidecarResolution {
    if let Some(dir) = exe_dir {
        let candidate = dir.join(sidecar_file_name(name));
        if candidate.is_file() {
            return SidecarResolution {
                path: candidate.to_string_lossy().into_owned(),
                beside_executable: true,
                resolved: true,
            };
        }
    }
    match path_lookup(name) {
        Ok(path) => SidecarResolution {
            path,
            beside_executable: false,
            resolved: true,
        },
        Err(_) => SidecarResolution {
            path: name.to_string(),
            beside_executable: false,
            resolved: false,
        },
    }
}

#[cfg(windows)]
fn sidecar_file_name(name: &str) -> String {
    format!("{name}.exe")
}
#[cfg(not(windows))]
fn sidecar_file_name(name: &str) -> String {
    name.to_string()
}

/// Marker embedded in every Cairn-generated script/`.cmd` shim so we only ever
/// overwrite our own shim, never a user's real file placed in `<cairn_home>/bin`.
pub const CAIRN_SHIM_MARKER: &str = "cairn-managed-shim";

/// Install a plain forwarder shim `<bin_dir>/<name>` → the absolute `target_bin`
/// (Unix symlink; Windows `<name>.cmd`). For tools that need no interception,
/// only PATH resolution (`cairn`, `bun`, `uv`, and the managed `codex`, which
/// `cairn_models::managed::ManagedTool` repoints at each release it
/// activates).
///
/// Best-effort and idempotent, mirroring `cli_install`'s semantics: an
/// already-correct shim is left alone, a stale one (old build path) is replaced,
/// and a real file that is not our shim is never clobbered. Failures are logged,
/// never fatal. The shim points at the sibling binary so it tracks app updates
/// (prod) and rebuilds (dev) automatically.
pub fn ensure_tool_shim(bin_dir: &Path, name: &str, target_bin: &str) {
    let target = PathBuf::from(target_bin);
    if !target.exists() {
        log::debug!("{name} shim skipped: {target_bin} does not exist");
        return;
    }
    if let Err(e) = std::fs::create_dir_all(bin_dir) {
        log::warn!(
            "{name} shim skipped: cannot create {}: {e}",
            bin_dir.display()
        );
        return;
    }
    #[cfg(unix)]
    install_symlink_shim_unix(bin_dir, name, &target);
    #[cfg(windows)]
    install_cmd_forwarder_windows(bin_dir, name, &target);
    #[cfg(not(any(unix, windows)))]
    let _ = target;
}

// Unix: symlink `<name>` -> the absolute bundled binary, so it tracks the target.
#[cfg(unix)]
fn install_symlink_shim_unix(bin_dir: &Path, name: &str, target: &Path) {
    let link = bin_dir.join(name);
    match std::fs::read_link(&link) {
        // Already points where we want.
        Ok(existing) if existing == target => return,
        // Stale symlink (old build path) — replace it.
        Ok(_) => {
            let _ = std::fs::remove_file(&link);
        }
        // A real file that isn't a symlink — don't clobber it.
        Err(_) if link.exists() => {
            log::warn!(
                "{name} shim skipped: {} exists and is not our symlink",
                link.display()
            );
            return;
        }
        Err(_) => {}
    }
    match std::os::unix::fs::symlink(target, &link) {
        Ok(()) => log::info!(
            "Installed `{name}` -> {} at {}",
            target.display(),
            link.display()
        ),
        Err(e) => log::warn!("Failed to install `{name}` shim at {}: {e}", link.display()),
    }
}

// Windows: symlinks need privilege, so write a `<name>.cmd` shim that calls the
// bundled binary by absolute path (tracks updates).
#[cfg(windows)]
fn install_cmd_forwarder_windows(bin_dir: &Path, name: &str, target: &Path) {
    let shim = bin_dir.join(format!("{name}.cmd"));
    let body = format!(
        "@echo off\r\nrem {CAIRN_SHIM_MARKER}\r\n\"{}\" %*\r\n",
        target.display()
    );
    let _ = write_shim_file_if_ours(&shim, &body, name);
}

/// Recognize the pre-marker legacy Windows forwarder body so an upgrade replaces
/// it instead of treating it as a foreign user file. Before the marker existed,
/// `cairn.cmd` was generated as exactly `@echo off` plus a single quoted-path
/// forwarding line (`"<abs>" %*`), with no marker. A two-line `.cmd` of that
/// exact shape is one of ours; the target path is intentionally NOT matched, so
/// a shim whose bundled path has since moved (a stale upgrade, or a dev
/// instance's vanished build path) is still recognized and refreshed instead of
/// leaving agent shells resolving a dead `cairn`.
fn is_legacy_cairn_forwarder(content: &str) -> bool {
    let lines: Vec<&str> = content.lines().collect();
    lines.len() == 2
        && lines[0].trim() == "@echo off"
        && lines[1].starts_with('"')
        && lines[1].ends_with("\" %*")
}

/// (Re)write a file-backed shim (`jj` script, or a `.cmd` forwarder on Windows)
/// only when it is absent, already one of ours (carries [`CAIRN_SHIM_MARKER`]),
/// or a legacy markerless Cairn forwarder we must migrate. A real user file is
/// left untouched. Returns true when the file now holds our shim (freshly
/// written or already ours), false when a foreign file was left alone or the
/// write failed.
fn write_shim_file_if_ours(path: &Path, body: &str, name: &str) -> bool {
    match std::fs::read_to_string(path) {
        // Already correct — no-op so a shim revision does not churn mtimes.
        Ok(existing) if existing == body => return true,
        // A real user file that isn't ours (and not a legacy markerless Cairn
        // forwarder we must migrate) — don't clobber it.
        Ok(existing)
            if !existing.contains(CAIRN_SHIM_MARKER) && !is_legacy_cairn_forwarder(&existing) =>
        {
            log::warn!(
                "{name} shim skipped: {} exists and is not our shim",
                path.display()
            );
            return false;
        }
        // Ours but stale — fall through and rewrite.
        Ok(_) => {}
        Err(_) if path.exists() => {
            log::warn!(
                "{name} shim skipped: cannot read existing {}",
                path.display()
            );
            return false;
        }
        // Absent — write.
        Err(_) => {}
    }
    match std::fs::write(path, body) {
        Ok(()) => {
            log::info!("Installed `{name}` shim at {}", path.display());
            true
        }
        Err(e) => {
            log::warn!("Failed to install `{name}` shim at {}: {e}", path.display());
            false
        }
    }
}

/// The Unix `jj` shim body: intercept `jj workspace update-stale` (the one
/// command jj advertises on a stale workspace, which raced the shared store in
/// the CAIRN-2422 incident), and exec the real jj for everything else —
/// honoring `$CAIRN_JJ_BIN` first (operator/test override), else the absolute
/// bundled path baked in at install time.
///
/// The interception ALWAYS narrates itself on stderr and names the escape hatch,
/// even though it still exits 0 so the `jj workspace update-stale && jj st`
/// idiom proceeds. This shim previously exited 0 in silence on the argument that
/// a no-op has nothing to report. That argument is wrong, and CAIRN-3223 priced
/// it: `jj` resolves through `<cairn_home>/bin` for agent shells AND for the
/// operator's interactive shell, so a real stale-store incident was diagnosed
/// against a command that exited clean and changed nothing — for an evening,
/// from two different shells, while real jj (verified on scratch stores against
/// jj 0.42) would have repaired it on the first try. A silent no-op is
/// indistinguishable from a successful repair, which is the one thing a
/// diagnostic surface may never be.
// Available in every test build, not just Unix ones: the shim-unwrapping guard
// below must understand BOTH generated formats on whichever platform runs the
// suite, mirroring `jj_shim_script_windows`.
#[cfg(any(unix, test))]
fn jj_shim_script_unix(jj_abs: &str) -> String {
    format!(
        r#"#!/bin/sh
# {CAIRN_SHIM_MARKER} (jj) — generated by env.rs. Cairn keeps workspaces current
# itself, serialized against concurrent store operations; hand-running
# jj workspace update-stale can race a rebase and drop sealed commits, so this
# shim intercepts exactly that one command and execs the real jj for everything
# else. The interception always says so: a silent clean exit reads as a repair.
if [ "$1" = "workspace" ] && [ "$2" = "update-stale" ]; then
  echo "cairn: intercepted 'jj workspace update-stale' and changed nothing. Cairn refreshes workspaces itself, serialized against store operations; a hand-run refresh can race a rebase and drop sealed commits. If you are diagnosing a stale workspace, run the real jj directly: \"${{CAIRN_JJ_BIN:-{jj_abs}}}\" workspace update-stale" 1>&2
  exit 0
fi
# The first two words past jj's global options name the command.
cairn_cmd=""
cairn_sub=""
cairn_skip=""
for cairn_arg in "$@"; do
  if [ -n "$cairn_skip" ]; then cairn_skip=""; continue; fi
  case "$cairn_arg" in
    --config|--config-file|-R|--repository|--at-op|--at-operation|--color) cairn_skip=1; continue ;;
    -*) continue ;;
  esac
  if [ -z "$cairn_cmd" ]; then cairn_cmd="$cairn_arg"; else cairn_sub="$cairn_arg"; break; fi
done
if [ -n "$CAIRN_CALLBACK_URL" ] && [ "$cairn_cmd" = "git" ] && {{ [ "$cairn_sub" = "import" ] || [ "$cairn_sub" = "fetch" ]; }}; then
  echo "cairn: refused 'jj git $cairn_sub' and changed nothing. In an agent shell it would import every ref of the project's checkout into the shared store, including a fork's upstream, which Cairn keeps out of the store unless it follows it. Cairn imports and fetches the store itself; read another revision with ?branch= or fetch through Cairn's own tools." 1>&2
  exit 1
fi
exec "${{CAIRN_JJ_BIN:-{jj_abs}}}" "$@"
"#
    )
}

/// The Windows `jj.cmd` shim body: same narrated interception + forwarding as
/// the Unix script, structured with `goto` labels rather than parenthesized
/// blocks.
#[cfg(any(windows, test))]
fn jj_shim_script_windows(jj_abs: &str) -> String {
    format!(
        "@echo off\r\nrem {CAIRN_SHIM_MARKER} (jj)\r\nif \"%~1\"==\"workspace\" if \"%~2\"==\"update-stale\" goto __cairn_stale\r\nsetlocal\r\nset \"__cairn_cmd=\"\r\nset \"__cairn_sub=\"\r\n:__cairn_scan\r\nif \"%~1\"==\"\" goto __cairn_scanned\r\nif \"%~1\"==\"--config\" goto __cairn_skip2\r\nif \"%~1\"==\"--config-file\" goto __cairn_skip2\r\nif \"%~1\"==\"-R\" goto __cairn_skip2\r\nif \"%~1\"==\"--repository\" goto __cairn_skip2\r\nif \"%~1\"==\"--at-op\" goto __cairn_skip2\r\nif \"%~1\"==\"--at-operation\" goto __cairn_skip2\r\nif \"%~1\"==\"--color\" goto __cairn_skip2\r\nset \"__cairn_arg=%~1\"\r\nif \"%__cairn_arg:~0,1%\"==\"-\" goto __cairn_skip1\r\nif defined __cairn_cmd goto __cairn_second\r\nset \"__cairn_cmd=%~1\"\r\ngoto __cairn_skip1\r\n:__cairn_second\r\nset \"__cairn_sub=%~1\"\r\ngoto __cairn_scanned\r\n:__cairn_skip2\r\nshift\r\n:__cairn_skip1\r\nshift\r\ngoto __cairn_scan\r\n:__cairn_scanned\r\nif defined CAIRN_CALLBACK_URL if \"%__cairn_cmd%\"==\"git\" if \"%__cairn_sub%\"==\"import\" goto __cairn_refuse\r\nif defined CAIRN_CALLBACK_URL if \"%__cairn_cmd%\"==\"git\" if \"%__cairn_sub%\"==\"fetch\" goto __cairn_refuse\r\nendlocal\r\nif defined CAIRN_JJ_BIN goto __cairn_envbin\r\n\"{jj_abs}\" %*\r\nexit /b %ERRORLEVEL%\r\n:__cairn_envbin\r\n\"%CAIRN_JJ_BIN%\" %*\r\nexit /b %ERRORLEVEL%\r\n:__cairn_stale\r\necho cairn: intercepted 'jj workspace update-stale' and changed nothing. Cairn refreshes workspaces itself; to diagnose a stale workspace run the real jj at \"{jj_abs}\" directly. 1>&2\r\nexit /b 0\r\n:__cairn_refuse\r\necho cairn: refused 'jj git %__cairn_sub%' and changed nothing. In an agent shell it would import every ref of the project's checkout into the shared store, including a fork's upstream, which Cairn keeps out of the store unless it follows it. Cairn imports and fetches the store itself. 1>&2\r\nexit /b 1\r\n"
    )
}

/// Maintain `<bin_dir>/jj` (Unix script, chmod 755) / `<bin_dir>/jj.cmd`
/// (Windows) forwarding to the resolved bundled `jj`, with the
/// `workspace update-stale` interception baked in (see [`jj_shim_script_unix`]).
/// Skips when the bundled jj does not resolve to a real path, so a
/// self-referential shim (which would infinitely re-exec itself, since
/// `<cairn_home>/bin` is first on PATH) is never written.
pub fn ensure_jj_shim_in(bin_dir: &Path, jj_binary: &str) {
    let target = PathBuf::from(jj_binary);
    if !target.exists() {
        log::debug!("jj shim skipped: {jj_binary} does not exist");
        return;
    }
    if let Err(e) = std::fs::create_dir_all(bin_dir) {
        log::warn!("jj shim skipped: cannot create {}: {e}", bin_dir.display());
        return;
    }
    #[cfg(unix)]
    install_jj_shim_unix(bin_dir, &target);
    #[cfg(windows)]
    install_jj_shim_windows(bin_dir, &target);
    #[cfg(not(any(unix, windows)))]
    let _ = target;
}

#[cfg(unix)]
fn install_jj_shim_unix(bin_dir: &Path, jj_target: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let shim = bin_dir.join("jj");
    let body = jj_shim_script_unix(&jj_target.to_string_lossy());
    if write_shim_file_if_ours(&shim, &body, "jj") {
        if let Ok(meta) = std::fs::metadata(&shim) {
            let mut perms = meta.permissions();
            perms.set_mode(0o755);
            if let Err(e) = std::fs::set_permissions(&shim, perms) {
                log::warn!("Failed to chmod jj shim {}: {e}", shim.display());
            }
        }
    }
}

#[cfg(windows)]
fn install_jj_shim_windows(bin_dir: &Path, jj_target: &Path) {
    let shim = bin_dir.join("jj.cmd");
    let body = jj_shim_script_windows(&jj_target.to_string_lossy());
    let _ = write_shim_file_if_ours(&shim, &body, "jj");
}

/// The real jj a Cairn-generated `jj` shim forwards to, or `None` when `bin` is
/// not one of our shims (a real binary is not UTF-8 and falls out here).
///
/// The crate's real-jj suites resolve their binary through this, because
/// `<cairn_home>/bin` leads PATH in agent shells and, once Cairn is installed,
/// in the developer's. A suite that resolved the shim would drive an
/// unconditional `jj workspace update-stale` no-op while believing it was
/// driving jj. Both generated formats are understood: the shim on PATH is
/// whichever one the host platform installed.
#[cfg(any(test, feature = "test-utils"))]
pub fn real_jj_behind_shim(bin: &str) -> Option<String> {
    let body = std::fs::read_to_string(resolve_executable(bin)?).ok()?;
    cairn_jj_shim_target(&body)
}

/// The forwarding target baked into a generated jj shim body.
///
/// Deliberately the BAKED absolute path rather than the `CAIRN_JJ_BIN` override
/// both formats prefer at runtime: the caller consulted that override before it
/// ever looked at a shim, so following it here would resolve a shim whose
/// override points at itself straight back to itself.
#[cfg(any(test, feature = "test-utils"))]
fn cairn_jj_shim_target(body: &str) -> Option<String> {
    if !body.contains(CAIRN_SHIM_MARKER) {
        return None;
    }
    // Unix: `exec "${CAIRN_JJ_BIN:-<abs>}" "$@"`.
    if let Some((_, rest)) = body.split_once("exec \"${CAIRN_JJ_BIN:-") {
        if let Some((target, _)) = rest.split_once("}\"") {
            if !target.is_empty() {
                return Some(target.to_string());
            }
        }
    }
    // Windows: `"<abs>" %*`, beside a `"%CAIRN_JJ_BIN%" %*` branch that is an
    // expansion rather than a path.
    body.lines()
        .filter_map(|line| line.trim().strip_suffix(" %*"))
        .filter_map(|quoted| quoted.strip_prefix('"')?.strip_suffix('"'))
        .find(|target| !target.is_empty() && !target.contains('%'))
        .map(ToOwned::to_owned)
}

/// Resolve a command name the way the host platform's launcher would: an
/// explicit path is taken as given, and a bare name searches PATH. On Windows
/// each candidate is probed with the PATHEXT extensions, which is how a bare
/// `jj` finds Cairn's generated `jj.cmd`.
#[cfg(any(test, feature = "test-utils"))]
fn resolve_executable(bin: &str) -> Option<PathBuf> {
    if Path::new(bin).is_absolute() || bin.contains('/') || bin.contains('\\') {
        return executable_candidates(PathBuf::from(bin), cfg!(windows)).find(|c| c.is_file());
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .find_map(|dir| executable_candidates(dir.join(bin), cfg!(windows)).find(|c| c.is_file()))
}

/// `base` itself, plus — when `windows`, and when `base` carries no extension —
/// `base` with each executable suffix. `.CMD` is always probed regardless of
/// what PATHEXT holds, because it is the extension Cairn itself generates and
/// therefore the one this lookup exists to find.
///
/// `windows` is a parameter rather than a `cfg!` so the probing has real
/// coverage on every platform that runs the suite, instead of only wherever a
/// Windows job happens to exist.
#[cfg(any(test, feature = "test-utils"))]
fn executable_candidates(base: PathBuf, windows: bool) -> std::vec::IntoIter<PathBuf> {
    let mut candidates = vec![base.clone()];
    if windows && base.extension().is_none() {
        let configured =
            std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".to_string());
        let mut suffixes: Vec<String> = configured
            .split(';')
            .map(str::trim)
            .filter(|ext| !ext.is_empty())
            .map(str::to_owned)
            .collect();
        if !suffixes.iter().any(|ext| ext.eq_ignore_ascii_case(".cmd")) {
            suffixes.push(".CMD".to_string());
        }
        for ext in suffixes {
            let mut name = base.as_os_str().to_os_string();
            name.push(ext);
            candidates.push(PathBuf::from(name));
        }
    }
    candidates.into_iter()
}

/// Find a binary by name using the user's PATH.
/// Returns the full path to the binary if found.
pub fn find_binary(name: &str) -> Result<String, String> {
    find_binary_in(name, get_user_path())
}

/// Resolve a binary against the same PATH agent-spawned shells use
/// ([`agent_shell_path`] — the host-owned `<cairn_home>/bin` shim dir ahead of
/// the resolved user PATH). A tool installed into the cairn bin dir resolves
/// here but not through [`find_binary`], which consults only [`get_user_path`].
/// Used to probe for `uv` before routing inline python through `uv run -`.
pub fn find_binary_on_agent_path(name: &str) -> Result<String, String> {
    find_binary_in(name, &agent_shell_path())
}

/// Shared implementation behind [`find_binary`] and [`find_binary_on_agent_path`]:
/// resolve `name` against an explicit `search_path` (`where` on Windows, an
/// in-process PATH walk on Unix, where a `which` subprocess under an explicit
/// PATH would itself be a `fork()`).
fn find_binary_in(name: &str, search_path: &str) -> Result<String, String> {
    #[cfg(windows)]
    {
        // On Windows, use 'where' command
        let output = Command::new("cmd")
            .args(["/c", &format!("where {}", name)])
            .env("PATH", search_path)
            .output()
            .map_err(|e| format!("Failed to find {}: {}", name, e))?;

        if !output.status.success() {
            return Err(format!("{} not found in PATH", name));
        }

        // 'where' can return multiple lines, take the first one
        let paths = String::from_utf8_lossy(&output.stdout);
        let path = paths.lines().next().unwrap_or("").trim().to_string();

        if path.is_empty() {
            return Err(format!("{} not found", name));
        }

        Ok(path)
    }

    #[cfg(not(windows))]
    {
        cairn_common::toolchain_path::resolve_spawn_program(name, search_path)
            .map(|path| path.to_string_lossy().into_owned())
            .ok_or_else(|| format!("{} not found in PATH", name))
    }
}

/// Create a Command with the user's PATH set and console hidden on Windows.
pub fn command(program: &str) -> Command {
    command_on_path(program, get_user_path())
}

/// Create a Command that runs under `search_path` as its PATH, with the console
/// hidden on Windows. The program is resolved against `search_path` before the
/// spawn (see [`cairn_common::toolchain_path::command_on_path`]); setting PATH
/// on a bare program name would otherwise push every such spawn onto `fork()`.
pub fn command_on_path(program: &str, search_path: &str) -> Command {
    #[allow(unused_mut)]
    let mut cmd = cairn_common::toolchain_path::command_on_path(program, search_path);

    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);

    cmd
}

/// Create a Command for git with the user's PATH set.
pub fn git() -> Command {
    #[cfg(any(test, feature = "test-utils"))]
    if std::env::var_os(GIT_UNAVAILABLE_FOR_TEST).is_some() {
        return command("cairn-test-git-is-unavailable");
    }
    command("git")
}

/// Set in a test process's environment, every [`git`] spawn names a program
/// that does not exist, as on a machine without Git. The user PATH is resolved
/// once per process and always includes the system directories, so this is
/// the only way a test can take Git away from the production resolver; set it
/// only in a child process, never in a shared test runner.
#[cfg(any(test, feature = "test-utils"))]
pub const GIT_UNAVAILABLE_FOR_TEST: &str = "CAIRN_TEST_GIT_UNAVAILABLE";

/// Create a Command for gh (GitHub CLI) with the user's PATH set.
pub fn gh() -> Command {
    command("gh")
}

#[cfg(test)]
#[cfg(not(windows))]
mod tests {
    use super::{
        cairn_jj_shim_target, ensure_jj_shim_in, ensure_tool_shim, executable_candidates,
        is_legacy_cairn_forwarder, jj_shim_script_unix, jj_shim_script_windows,
        real_jj_behind_shim, resolve_sidecar_from, uv_cache_dir_with_test_override,
        write_shim_file_if_ours, CAIRN_SHIM_MARKER,
    };
    use std::path::PathBuf;

    /// The lookup is an in-process PATH walk now, and it must answer the way
    /// `which` did: the first executable entry, skipping files that cannot run.
    #[test]
    fn find_binary_in_returns_the_first_executable_and_skips_the_rest() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let plain = temp.path().join("plain");
        let runnable = temp.path().join("runnable");
        std::fs::create_dir_all(&plain).unwrap();
        std::fs::create_dir_all(&runnable).unwrap();
        for (dir, mode) in [(&plain, 0o644), (&runnable, 0o755)] {
            let tool = dir.join("tool");
            std::fs::write(&tool, b"#!/bin/sh\n").unwrap();
            std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        let search_path = format!("{}:{}", plain.display(), runnable.display());

        assert_eq!(
            super::find_binary_in("tool", &search_path).unwrap(),
            runnable.join("tool").display().to_string()
        );
        assert!(super::find_binary_in("absent", &search_path).is_err());
        assert!(super::find_binary_in("tool", &plain.display().to_string()).is_err());
    }

    #[test]
    fn sidecar_resolution_says_whether_it_was_beside_the_executable() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("jj"), b"").unwrap();
        let on_path = |name: &str| Ok(format!("/usr/bin/{name}"));

        let beside = resolve_sidecar_from(Some(dir.path()), "jj", on_path);
        assert!(beside.beside_executable && beside.resolved);
        assert_eq!(beside.path, dir.path().join("jj").to_string_lossy());

        // Absent beside the executable, the PATH answer still comes back, but
        // it says so: this is the fallback that once selected a foreign `cairn`.
        let fallback = resolve_sidecar_from(Some(dir.path()), "cairn-cmd", on_path);
        assert!(!fallback.beside_executable && fallback.resolved);
        assert_eq!(fallback.path, "/usr/bin/cairn-cmd");

        // Found nowhere, the bare name comes back and says it resolved to
        // nothing: a later spawn of it will fail.
        let bare = resolve_sidecar_from(None, "uv", |_: &str| Err("missing".to_string()));
        assert_eq!(
            (bare.path.as_str(), bare.beside_executable, bare.resolved),
            ("uv", false, false)
        );
    }

    #[test]
    fn agent_cli_shim_creates_and_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let target = dir.path().join("cairn-cmd");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        ensure_tool_shim(&bin, "cairn", &target_str);
        let link = bin.join("cairn");
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        // Second call is a no-op and leaves the correct symlink in place.
        ensure_tool_shim(&bin, "cairn", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
    }

    #[test]
    fn agent_cli_shim_replaces_stale_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let stale = dir.path().join("old-cairn-cmd");
        std::fs::write(&stale, b"x").unwrap();
        let link = bin.join("cairn");
        std::os::unix::fs::symlink(&stale, &link).unwrap();

        let target = dir.path().join("cairn-cmd");
        std::fs::write(&target, b"y").unwrap();
        ensure_tool_shim(&bin, "cairn", &target.to_string_lossy());
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
    }

    #[test]
    fn agent_cli_shim_never_clobbers_real_file() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let link = bin.join("cairn");
        std::fs::write(&link, b"user's own cairn").unwrap();

        let target = dir.path().join("cairn-cmd");
        std::fs::write(&target, b"y").unwrap();
        ensure_tool_shim(&bin, "cairn", &target.to_string_lossy());
        // Untouched: still a real file (not a symlink) with its original bytes.
        assert!(std::fs::read_link(&link).is_err());
        assert_eq!(std::fs::read(&link).unwrap(), b"user's own cairn");
    }

    #[test]
    fn agent_cli_shim_skips_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        ensure_tool_shim(&bin, "cairn", "/nonexistent/cairn-cmd");
        assert!(!bin.join("cairn").exists());
    }

    #[test]
    fn dev_instance_routing_env_covers_both_routing_vars() {
        use super::DEV_INSTANCE_ROUTING_ENV;
        // Both vars are load-bearing (see the const's doc): stripping only one
        // still lets a worktree command reach the shared dev target dir.
        assert!(DEV_INSTANCE_ROUTING_ENV.contains(&"CAIRN_INSTANCE"));
        assert!(DEV_INSTANCE_ROUTING_ENV.contains(&"CARGO_TARGET_DIR"));
        assert_eq!(DEV_INSTANCE_ROUTING_ENV.len(), 2);
    }

    #[test]
    fn bun_forwarder_shim_creates_replaces_and_never_clobbers() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let target = dir.path().join("bun");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        // Created as a symlink to the bundled bun, idempotently.
        ensure_tool_shim(&bin, "bun", &target_str);
        let link = bin.join("bun");
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
        ensure_tool_shim(&bin, "bun", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        // A stale symlink (old build path) is replaced.
        std::fs::remove_file(&link).unwrap();
        let stale = dir.path().join("old-bun");
        std::fs::write(&stale, b"x").unwrap();
        std::os::unix::fs::symlink(&stale, &link).unwrap();
        ensure_tool_shim(&bin, "bun", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        // A real user file is never clobbered.
        std::fs::remove_file(&link).unwrap();
        std::fs::write(&link, b"user's own bun").unwrap();
        ensure_tool_shim(&bin, "bun", &target_str);
        assert!(std::fs::read_link(&link).is_err());
        assert_eq!(std::fs::read(&link).unwrap(), b"user's own bun");
    }

    #[test]
    fn bun_forwarder_shim_skips_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        ensure_tool_shim(&bin, "bun", "/nonexistent/bun");
        assert!(!bin.join("bun").exists());
    }

    #[test]
    fn uv_cache_test_override_requires_a_nonempty_absolute_path() {
        let default = PathBuf::from("/cairn/uv-cache");
        assert_eq!(
            uv_cache_dir_with_test_override(default.clone(), None),
            default
        );
        assert_eq!(
            uv_cache_dir_with_test_override(default.clone(), Some("".into())),
            default
        );
        assert_eq!(
            uv_cache_dir_with_test_override(default.clone(), Some("relative/cache".into())),
            default
        );
        assert_eq!(
            uv_cache_dir_with_test_override(default, Some("/slot/scratch/uv-cache".into())),
            PathBuf::from("/slot/scratch/uv-cache")
        );
    }

    #[test]
    fn uv_forwarder_shim_creates_replaces_and_never_clobbers() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let target = dir.path().join("uv");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        // Created as a symlink to the bundled uv, idempotently.
        ensure_tool_shim(&bin, "uv", &target_str);
        let link = bin.join("uv");
        assert_eq!(std::fs::read_link(&link).unwrap(), target);
        ensure_tool_shim(&bin, "uv", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        // A stale symlink (old build path) is replaced.
        std::fs::remove_file(&link).unwrap();
        let stale = dir.path().join("old-uv");
        std::fs::write(&stale, b"x").unwrap();
        std::os::unix::fs::symlink(&stale, &link).unwrap();
        ensure_tool_shim(&bin, "uv", &target_str);
        assert_eq!(std::fs::read_link(&link).unwrap(), target);

        // A real user file is never clobbered.
        std::fs::remove_file(&link).unwrap();
        std::fs::write(&link, b"user's own uv").unwrap();
        ensure_tool_shim(&bin, "uv", &target_str);
        assert!(std::fs::read_link(&link).is_err());
        assert_eq!(std::fs::read(&link).unwrap(), b"user's own uv");
    }

    #[test]
    fn uv_forwarder_shim_skips_missing_target() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        ensure_tool_shim(&bin, "uv", "/nonexistent/uv");
        assert!(!bin.join("uv").exists());
    }

    #[test]
    fn jj_shim_script_unix_narrates_its_interception_and_forwards() {
        let script = jj_shim_script_unix("/opt/cairn/jj");
        assert!(script.starts_with("#!/bin/sh\n"));
        assert!(script.contains(CAIRN_SHIM_MARKER));
        // Intercepts exactly `workspace update-stale` and exits 0, so the common
        // `jj workspace update-stale && jj st` idiom still reaches `jj st`.
        assert!(script.contains(r#"if [ "$1" = "workspace" ] && [ "$2" = "update-stale" ]; then"#));
        assert!(script.contains("exit 0"));
        // The interception must NEVER be silent: an unexplained clean exit is
        // indistinguishable from a successful repair, which is what made
        // CAIRN-3223's stale store cost an evening to diagnose.
        assert!(script.contains("1>&2"));
        assert!(script.contains("changed nothing"));
        // And it must name the escape hatch — the real jj, by resolvable path.
        assert!(script.contains(r#"\"${CAIRN_JJ_BIN:-/opt/cairn/jj}\" workspace update-stale"#));
        // Backticks inside the double-quoted message would be command
        // substitution under /bin/sh; the message quotes with apostrophes.
        assert!(!script.contains('`'));
        // Otherwise forwards to $CAIRN_JJ_BIN, else the baked absolute bundled jj.
        assert!(script.contains(r#"exec "${CAIRN_JJ_BIN:-/opt/cairn/jj}" "$@""#));
    }

    /// The shim-unwrapping guard must understand BOTH generated formats, on
    /// whichever platform runs the suite. It previously read only the Unix
    /// script, so a Windows developer with Cairn installed kept `jj.cmd` as the
    /// binary under test: ordinary commands forwarded, but `update_stale` was
    /// intercepted, and the real-jj staleness suite tested the no-op.
    #[test]
    fn shim_forwarding_target_is_read_from_both_generated_formats() {
        assert_eq!(
            cairn_jj_shim_target(&jj_shim_script_unix("/opt/cairn/jj")).as_deref(),
            Some("/opt/cairn/jj")
        );
        assert_eq!(
            cairn_jj_shim_target(&jj_shim_script_windows("C:\\cairn\\jj.exe")).as_deref(),
            Some("C:\\cairn\\jj.exe"),
            "the baked absolute path, never the `%CAIRN_JJ_BIN%` forwarding branch"
        );
        // Anything that is not one of ours is left alone — including a
        // hand-written forwarder that happens to exec jj.
        assert_eq!(
            cairn_jj_shim_target("#!/bin/sh\nexec /usr/bin/jj \"$@\"\n"),
            None
        );
        assert_eq!(cairn_jj_shim_target(""), None);
    }

    /// The installed shim resolves back to its target, and a real binary is not
    /// mistaken for one. Exercises whichever format this platform installs.
    #[test]
    fn real_jj_behind_shim_unwraps_the_installed_shim() {
        let dir = tempfile::tempdir().unwrap();
        let bin_dir = dir.path().join("bin");
        let target = dir.path().join("jj-real");
        std::fs::write(&target, b"#!/bin/sh\n").unwrap();
        let target_str = target.to_string_lossy().to_string();

        ensure_jj_shim_in(&bin_dir, &target_str);
        let shim = bin_dir.join(if cfg!(windows) { "jj.cmd" } else { "jj" });
        assert!(shim.is_file(), "the platform's shim was installed");
        assert_eq!(
            real_jj_behind_shim(&shim.to_string_lossy()).as_deref(),
            Some(target_str.as_str())
        );
        assert_eq!(
            real_jj_behind_shim(&target_str),
            None,
            "a non-shim file is not unwrapped"
        );
    }

    /// A bare command name must probe the Windows executable extensions, or a
    /// bare `jj` never finds the `jj.cmd` Cairn generates there. Both modes are
    /// exercised on every platform.
    #[test]
    fn executable_candidates_probe_the_windows_extensions() {
        let base = PathBuf::from("somedir").join("jj");

        let windows: Vec<String> = executable_candidates(base.clone(), true)
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            windows[0],
            base.to_string_lossy(),
            "the bare name is tried first"
        );
        assert!(
            windows
                .iter()
                .any(|n| n.to_ascii_lowercase().ends_with(".cmd")),
            "`.cmd` is always probed, whatever PATHEXT holds: {windows:?}"
        );

        let posix: Vec<PathBuf> = executable_candidates(base, false).collect();
        assert_eq!(
            posix.len(),
            1,
            "no extension probing off Windows: {posix:?}"
        );

        // An explicit extension is never re-suffixed.
        let explicit = PathBuf::from("somedir").join("jj.cmd");
        assert_eq!(executable_candidates(explicit, true).count(), 1);
    }

    /// The Windows shim scans past the same global options, keeps its scan
    /// variables local, and refuses with exit 1.
    #[test]
    fn jj_shim_script_windows_refuses_past_global_options() {
        let script = jj_shim_script_windows("C:\\cairn\\jj.exe");
        for option in [
            "--config",
            "--config-file",
            "-R",
            "--repository",
            "--at-op",
            "--at-operation",
            "--color",
        ] {
            assert!(
                script.contains(&format!("if \"%~1\"==\"{option}\" goto __cairn_skip2")),
                "{option}"
            );
        }
        assert!(script.contains("if \"%__cairn_arg:~0,1%\"==\"-\" goto __cairn_skip1"));
        assert!(script.contains("setlocal\r\n"));
        assert!(script.contains(
            "if defined CAIRN_CALLBACK_URL if \"%__cairn_cmd%\"==\"git\" if \"%__cairn_sub%\"==\"fetch\" goto __cairn_refuse"
        ));
        assert!(script.ends_with("exit /b 1\r\n"));
    }

    #[test]
    fn jj_shim_script_windows_narrates_its_interception_and_forwards() {
        let script = jj_shim_script_windows("C:\\cairn\\jj.exe");
        assert!(script.contains(CAIRN_SHIM_MARKER));
        assert!(script.contains("if \"%~1\"==\"workspace\" if \"%~2\"==\"update-stale\" goto"));
        // Narrated interception, same contract as the Unix script.
        assert!(script.contains("1>&2"));
        assert!(script.contains("changed nothing"));
        assert!(script.contains("exit /b 0"));
        // Prefers CAIRN_JJ_BIN, else the baked absolute bundled jj.
        assert!(script.contains("\"%CAIRN_JJ_BIN%\" %*"));
        assert!(script.contains("\"C:\\cairn\\jj.exe\" %*"));
    }

    /// Through the real installed shim: in an agent shell (one carrying
    /// `CAIRN_CALLBACK_URL`) a general `jj git import` or `jj git fetch` is
    /// refused before the real jj runs; any other command, and the same
    /// command in the operator's own shell, is forwarded.
    #[test]
    fn jj_shim_refuses_general_imports_and_fetches_in_agent_shells() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let ran = dir.path().join("ran");
        let jj = dir.path().join("jj-real");
        std::fs::write(
            &jj,
            format!("#!/bin/sh\necho \"$@\" >> {}\n", ran.display()),
        )
        .unwrap();
        std::fs::set_permissions(&jj, std::fs::Permissions::from_mode(0o755)).unwrap();
        ensure_jj_shim_in(&bin, &jj.to_string_lossy());
        let run = |agent: bool, args: &[&str]| {
            let mut command = std::process::Command::new(bin.join("jj"));
            command.args(args).env_remove("CAIRN_JJ_BIN");
            if agent {
                command.env("CAIRN_CALLBACK_URL", "http://127.0.0.1:1");
            } else {
                command.env_remove("CAIRN_CALLBACK_URL");
            }
            command.output().unwrap()
        };
        let forwarded = || std::fs::read_to_string(&ran).unwrap_or_default();

        let refused_forms: &[&[&str]] = &[
            &["git", "import"],
            &["git", "fetch"],
            &["--config", "x=1", "git", "import"],
            &["--config=x=1", "git", "fetch"],
            &["--config-file", "/tmp/c.toml", "git", "import"],
            &["-R", "/store", "git", "fetch"],
            &["--repository=/store", "git", "import"],
            &["--at-op", "abc", "git", "import"],
            &["--at-operation=abc", "git", "fetch"],
            &[
                "--ignore-working-copy",
                "--no-pager",
                "--quiet",
                "git",
                "import",
            ],
            &["--color", "never", "git", "fetch"],
            &["--color=never", "git", "--quiet", "import"],
        ];
        for form in refused_forms {
            let refused = run(true, form);
            assert_eq!(refused.status.code(), Some(1), "{form:?}");
            let sub = form
                .iter()
                .rev()
                .find(|word| !word.starts_with('-'))
                .unwrap();
            let stderr = String::from_utf8_lossy(&refused.stderr);
            assert!(
                stderr.contains(&format!("refused 'jj git {sub}'")),
                "{stderr}"
            );
            assert!(stderr.contains("upstream"), "{stderr}");
        }
        assert_eq!(forwarded(), "", "the real jj never ran");

        assert!(run(true, &["git", "push"]).status.success());
        assert!(run(true, &["--config", "x=1", "log", "-r", "git"])
            .status
            .success());
        assert!(run(false, &["git", "import"]).status.success());
        assert_eq!(
            forwarded(),
            "git push\n--config x=1 log -r git\ngit import\n"
        );
    }

    #[test]
    fn jj_shim_install_writes_executable_script_and_never_clobbers() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        let jj = dir.path().join("jj-bundled");
        std::fs::write(&jj, b"#!/bin/sh\n").unwrap();
        let jj_str = jj.to_string_lossy().to_string();

        ensure_jj_shim_in(&bin, &jj_str);
        let shim = bin.join("jj");
        assert!(shim.exists(), "jj shim script written");
        let mode = std::fs::metadata(&shim).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o755, "jj shim is executable");
        let body = std::fs::read_to_string(&shim).unwrap();
        assert!(body.contains(CAIRN_SHIM_MARKER));
        assert!(body.contains(&format!("${{CAIRN_JJ_BIN:-{jj_str}}}")));

        // Idempotent.
        ensure_jj_shim_in(&bin, &jj_str);
        assert_eq!(std::fs::read_to_string(&shim).unwrap(), body);

        // A foreign file (no marker) is never clobbered.
        std::fs::write(&shim, b"#!/bin/sh\necho user jj\n").unwrap();
        ensure_jj_shim_in(&bin, &jj_str);
        assert_eq!(
            std::fs::read_to_string(&shim).unwrap(),
            "#!/bin/sh\necho user jj\n",
            "a user's own jj file is left untouched"
        );

        // A missing bundled jj skips the shim entirely (no self-referential loop).
        let bin2 = dir.path().join("bin2");
        ensure_jj_shim_in(&bin2, "/nonexistent/jj");
        assert!(!bin2.join("jj").exists());
    }

    #[test]
    fn legacy_markerless_cairn_cmd_is_recognized_and_migrated() {
        // The pre-marker generator wrote exactly this shape; the absolute path
        // here has since moved (the stale-upgrade case the marker guard must not
        // mistake for a foreign file).
        let legacy = "@echo off\r\n\"C:/old/build/cairn-cmd.exe\" %*\r\n";
        assert!(is_legacy_cairn_forwarder(legacy));

        let dir = tempfile::tempdir().unwrap();
        let shim = dir.path().join("cairn.cmd");
        std::fs::write(&shim, legacy).unwrap();
        let new_body =
            format!("@echo off\r\nrem {CAIRN_SHIM_MARKER}\r\n\"C:/new/cairn-cmd.exe\" %*\r\n");
        assert!(
            write_shim_file_if_ours(&shim, &new_body, "cairn"),
            "a legacy markerless cairn.cmd is migrated, not treated as foreign"
        );
        assert_eq!(std::fs::read_to_string(&shim).unwrap(), new_body);
    }

    #[test]
    fn foreign_cmd_without_marker_is_not_clobbered() {
        let foreign = "@echo off\r\necho the user's own script\r\n";
        assert!(!is_legacy_cairn_forwarder(foreign));

        let dir = tempfile::tempdir().unwrap();
        let shim = dir.path().join("cairn.cmd");
        std::fs::write(&shim, foreign).unwrap();
        let new_body = format!("@echo off\r\nrem {CAIRN_SHIM_MARKER}\r\n\"x\" %*\r\n");
        assert!(
            !write_shim_file_if_ours(&shim, &new_body, "cairn"),
            "a foreign .cmd without the marker is left untouched"
        );
        assert_eq!(std::fs::read_to_string(&shim).unwrap(), foreign);
    }
}
