use std::future::Future;
use std::path::Path;
use std::time::Duration;

use cairn_common::installation_move::{
    read_record, remove_record, write_record, ExportChoices, MoveDirection, MovePhase, MoveRecord,
    Reservation, ReturnTrip, SshDestination, RECORD_VERSION,
};
use cairn_db::storage::installation_moves::{newest_detail, MoveAct};
use cairn_db::storage::LocalDb;
use serde::Deserialize;

use super::check::{check, refuse_open_sign_ins};
use super::export::blocking;
use super::BuildIdentity;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::mcp_oauth::drain_renewals;
use cairn_core_base::backup::now_ms;
use cairn_core_base::quiesce::QuiesceGuard;

pub const BEGIN_COMMAND: &str = "installation_move_begin";
const LOGIN_WAIT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BeginRequest {
    #[serde(default)]
    pub destination: Option<SshDestination>,
    #[serde(default)]
    pub returning: bool,
    #[serde(default)]
    pub choices: ExportChoices,
}

// WHY: only after the record says `quiet`. From then on no renewal starts, so taking every lease once
// proves that none is still running.
pub(super) async fn settle_logins(orch: &Orchestrator) -> Result<(), String> {
    blocking(|| drain_renewals(LOGIN_WAIT)).await?;
    let held = orch.clone();
    blocking(move || held.subscriptions().drain_renewals(&held, LOGIN_WAIT)).await
}

// WHY: after the drain and the last look for open sign-ins. A Claude sign-in that ended in between was
// refused, and its login is still in its CLI home.
pub(super) async fn refuse_left_in_cli_homes(orch: &Orchestrator) -> Result<(), String> {
    let held = orch.clone();
    blocking(move || held.subscriptions().settle_cli_logins(&held, false)).await
}

const NOT_MOVED_HERE: &str =
    "This installation was not moved to this machine, so there is no machine for it to return to";

// WHY: read from the approval that brought the installation here, which its operator signed, so nobody
// who asks for a return can name another place for it.
async fn came_from(db: &LocalDb) -> Result<String, String> {
    newest_detail(db, MoveAct::Installed)
        .await
        .map_err(|error| format!("The move's history could not be read: {error}"))?
        .and_then(|detail| {
            let terms = &detail["approval"]["terms"];
            // WHY: an installation that came back here is at home, and has nowhere to return to.
            if terms["direction"] != MoveDirection::Outbound.as_str() {
                return None;
            }
            terms["sourceHome"].as_str().map(str::to_string)
        })
        .ok_or_else(|| NOT_MOVED_HERE.into())
}

fn put_back(home: &Path, earlier: Option<&MoveRecord>) -> std::io::Result<()> {
    match earlier {
        Some(record) => write_record(home, record),
        None => remove_record(home),
    }
}

// WHY: work is stopped last. Everything before it can fail and leave Cairn running as it was, with
// the earlier record back in place. A stop in between leaves a quiet home, which can be abandoned.
pub async fn begin(
    orch: &Orchestrator,
    request: BeginRequest,
    build: BuildIdentity,
    build_id: &str,
    stop_work: impl Future<Output = Result<QuiesceGuard, String>>,
) -> Result<String, String> {
    let home = orch.config_dir.as_path();
    let _step = orch.backups.move_exports.step().await;
    let return_trip = match (&request.destination, request.returning) {
        (Some(destination), false) => {
            destination.check()?;
            None
        }
        (None, true) => Some(ReturnTrip::Leaving {
            to_home: came_from(&orch.db.local).await?,
        }),
        _ => return Err("Name the other machine, or ask for a return, and not both".into()),
    };
    if let Some(refusal) = check(orch, &request.choices, build).await?.refusal() {
        return Err(refusal);
    }
    let taking = orch.clone();
    blocking(move || taking.subscriptions().settle_cli_logins(&taking, true)).await?;
    let earlier = read_record(home)?;
    let record = MoveRecord {
        return_trip,
        version: RECORD_VERSION,
        move_id: uuid::Uuid::new_v4().to_string(),
        since_ms: now_ms(),
        destination: request.destination,
        state: MovePhase::Quiet {
            // WHY: the Mac takes the installation back itself, so it needs no access to another machine.
            reservation: if request.returning {
                Reservation::NotOwed
            } else {
                Reservation::Owed
            },
            build_id: Some(build_id.to_string()),
            export: None,
            choices: request.choices,
        },
    };
    write_record(home, &record)
        .map_err(|error| format!("The move could not be recorded: {error}"))?;
    let stopped = async {
        settle_logins(orch).await?;
        // WHY: one can start between the check and the record.
        refuse_open_sign_ins(orch)?;
        refuse_left_in_cli_homes(orch).await?;
        stop_work.await
    }
    .await;
    match stopped {
        Ok(guard) => {
            guard.commit();
            Ok(record.move_id)
        }
        Err(reason) => match put_back(home, earlier.as_ref()) {
            Ok(()) => Err(reason),
            Err(error) => Err(format!(
                "{reason}. The move's record could not be taken back either: {error}. Restart Cairn, then abandon the move"
            )),
        },
    }
}
