use cairn_common::installation_move::{BoxOffer, MoveDirection, MoveTerms, MovedSnapshot};
use cairn_db::storage::security_keys::SecurityKeyScope;
use cairn_db::storage::LocalDb;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::approval::{journaled, verify, Proved, SignedApproval, VerifiedApproval};
use super::export::newest;
use super::BuildIdentity;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TargetConfirmation {
    pub approval_sha256: String,
    pub build: BuildIdentity,
}

pub struct ReleaseStep<'a> {
    pub move_id: &'a str,
    pub direction: MoveDirection,
    pub offer: &'a BoxOffer,
    pub snapshot: &'a MovedSnapshot,
    pub source_machine: &'a str,
    pub source_home: &'a str,
    pub build: &'a BuildIdentity,
    pub confirmation: &'a TargetConfirmation,
    pub now_ms: i64,
}

pub struct InstallStep<'a> {
    pub move_id: &'a str,
    pub direction: MoveDirection,
    pub offer: &'a BoxOffer,
    pub snapshot: &'a MovedSnapshot,
    pub target_home: &'a str,
}

fn digest(approval: &SignedApproval) -> Result<String, String> {
    serde_json::to_vec(approval)
        .map(|bytes| hex::encode(Sha256::digest(bytes)))
        .map_err(|error| error.to_string())
}

fn fits(
    terms: &MoveTerms,
    move_id: &str,
    direction: MoveDirection,
    offer: &BoxOffer,
    snapshot: &MovedSnapshot,
) -> Result<(), String> {
    if terms.move_id != move_id {
        return Err(format!(
            "The approval is for move {}, not move {move_id}",
            terms.move_id
        ));
    }
    if terms.direction != direction {
        return Err("The approval is for a move in the other direction".into());
    }
    if &terms.offer != offer {
        return Err(format!(
            "The target machine's keys are not the ones that were approved. Approved: {}. Found: {}",
            terms.offer.fingerprint(),
            offer.fingerprint()
        ));
    }
    if &terms.snapshot != snapshot {
        return Err(format!(
            "The approval is for snapshot {}, and this is snapshot {} or a changed copy. Abandon this move and start a new one",
            terms.snapshot.snapshot_id, snapshot.snapshot_id
        ));
    }
    Ok(())
}

fn in_time(terms: &MoveTerms, now_ms: i64) -> Result<(), String> {
    if now_ms < terms.release_by_ms {
        Ok(())
    } else {
        Err("The approval's time to release the data key has passed; approve the move again".into())
    }
}

// WHY: `None` asks the operator again. An approval whose key was revoked, whose time is over or whose
// copy was replaced would only be refused later, by the release.
pub async fn approval_in_force(
    home: &std::path::Path,
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now_ms: i64,
) -> Result<Option<SignedApproval>, String> {
    let (move_id, snapshot) = newest(home)?;
    let Some((approval, _)) = journaled(db, scope, &move_id).await? else {
        return Ok(None);
    };
    let in_force = verify(db, scope, &approval).await.is_ok()
        && approval.terms.snapshot == snapshot
        && in_time(&approval.terms, now_ms).is_ok();
    Ok(in_force.then_some(approval))
}

pub async fn authorize_release(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    step: ReleaseStep<'_>,
) -> Result<SignedApproval, String> {
    let (approval, local_check) = journaled(db, scope, step.move_id)
        .await?
        .ok_or("This move has not been approved")?;
    let VerifiedApproval { terms, proved } = verify(db, scope, &approval).await?;
    fits(
        &terms,
        step.move_id,
        step.direction,
        step.offer,
        step.snapshot,
    )?;
    in_time(&terms, step.now_ms)?;
    if terms.source_machine != step.source_machine || terms.source_home != step.source_home {
        return Err(format!(
            "The approval is for the installation in {} on {}, not this one",
            terms.source_home, terms.source_machine
        ));
    }
    if proved == Proved::TouchOnly && !local_check {
        return Err("The approval shows only a security key's touch; approve the move again with Touch ID or your password".into());
    }
    if !step.build.matches(&step.confirmation.build) {
        return Err("The two machines do not run the same Cairn build".into());
    }
    if step.confirmation.approval_sha256 != digest(&approval)? {
        return Err("The target machine has not confirmed this approval".into());
    }
    Ok(approval)
}

// WHY: this does not check the release deadline. By the time a packet arrives the source is already
// closed, so refusing a late one would leave the installation unable to run anywhere.
pub async fn authorize_install(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    approval: &SignedApproval,
    step: &InstallStep<'_>,
) -> Result<VerifiedApproval, String> {
    let verified = verify(db, scope, approval).await?;
    fits(
        &verified.terms,
        step.move_id,
        step.direction,
        step.offer,
        step.snapshot,
    )?;
    if verified.terms.target_home != step.target_home {
        return Err(format!(
            "The approval sends the installation to {}, not {}",
            verified.terms.target_home, step.target_home
        ));
    }
    Ok(verified)
}

// WHY: run on the target before the key leaves, against the registry `restore` placed there. An
// approval the target would refuse is then found while the source can still start.
pub async fn confirm_on_target(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    approval: &SignedApproval,
    step: &InstallStep<'_>,
    build: &BuildIdentity,
    now_ms: i64,
) -> Result<TargetConfirmation, String> {
    let verified = authorize_install(db, scope, approval, step).await?;
    in_time(&verified.terms, now_ms)?;
    Ok(TargetConfirmation {
        approval_sha256: digest(approval)?,
        build: build.clone(),
    })
}
