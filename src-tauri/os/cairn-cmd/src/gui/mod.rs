mod add;
#[cfg(unix)]
mod bridge;
#[cfg(unix)]
mod enroll;
#[cfg(unix)]
mod open;

use std::path::PathBuf;

#[derive(clap::Subcommand, Clone, Debug)]
pub(crate) enum GuiCommand {
    /// Install the Cairn GUI on an SSH-reachable Linux device and enroll it.
    ///
    /// Probes the device, then waits for you to approve it in Settings >
    /// Remote devices on this machine. Ctrl-C cancels.
    Add(add::AddArgs),
    /// Enroll this device with a runner.
    ///
    /// To enroll by hand, run it with --request first and paste the line it
    /// prints into Settings > Remote devices. `gui add` runs it for you.
    Enroll(EnrollArgs),
    /// Print the signed manifest of the runner's current GUI bundle.
    Manifest(ManifestArgs),
    /// Open the Cairn GUI in a browser through a loopback bridge to the runner.
    Open(OpenArgs),
}

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct EnrollArgs {
    /// Print this device's host details for the operator to approve, and stop.
    #[arg(long, conflicts_with_all = ["bootstrap", "state", "bundle"])]
    pub(crate) request: bool,
    /// The staged bootstrap file.
    #[arg(long, required_unless_present = "request")]
    pub(crate) bootstrap: Option<PathBuf>,
    /// Directory that receives the device state.
    #[arg(long, required_unless_present = "request")]
    pub(crate) state: Option<PathBuf>,
    /// The staged GUI bundle directory.
    #[arg(long, required_unless_present = "request")]
    pub(crate) bundle: Option<PathBuf>,
}

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct ManifestArgs {
    #[arg(long)]
    pub(crate) bootstrap: PathBuf,
    #[arg(long)]
    pub(crate) state: PathBuf,
}

#[derive(clap::Args, Clone, Debug)]
pub(crate) struct OpenArgs {
    #[arg(long, hide = true)]
    pub(crate) root: Option<PathBuf>,
}

pub(crate) async fn run(command: GuiCommand) -> i32 {
    match command {
        GuiCommand::Add(args) => add::run(args).await,
        #[cfg(unix)]
        GuiCommand::Enroll(args) => enroll::run_enroll(args).await,
        #[cfg(unix)]
        GuiCommand::Manifest(args) => enroll::run_manifest(args).await,
        #[cfg(unix)]
        GuiCommand::Open(args) => open::run(args).await,
        #[cfg(not(unix))]
        GuiCommand::Enroll(_) | GuiCommand::Manifest(_) | GuiCommand::Open(_) => {
            eprintln!("cairn gui enroll, manifest and open run on the Linux device; they are not supported on this platform. Use `cairn gui add` here.");
            1
        }
    }
}
