use std::path::Path;

use cairn_common::installation_move::{
    read_record, write_record, BoxOffer, KeyPacket, MoveBinding, MovePhase, MoveRecord, OtherSide,
    RetiredCopy, ReturnTrip,
};
use cairn_core_base::account::device_enrollment::remote_client;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::installation_moves::{self, MoveAct};
use cairn_secret_store::custody::KeyCustody;
use cairn_secret_store::handoff::{
    answer_never_started, destroy_moved_key, never_started_is_proved, HandoffRefusal, NeverStarted,
    RecipientKey, RecipientPublicKey,
};
use serde::{Deserialize, Serialize};

use super::target::{event, journal, remove_copy, BEING_CLEARED};
use cairn_core_base::backup::now_ms;

// WHY: the packet travels with the question, because a machine that never installed it needs it, with
// its one-use key, to answer.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetireOrder {
    pub claim: NeverStarted,
    pub packet: KeyPacket,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Retired {
    pub move_id: String,
    pub answer: String,
}

pub struct OneUseKey<'a> {
    pub held: Option<&'a RecipientKey>,
    pub destroy: &'a (dyn Fn(&str) -> Result<(), String> + Sync),
}

pub(super) fn write(home: &Path, record: &MoveRecord) -> Result<(), String> {
    write_record(home, record).map_err(|error| format!("The move could not be recorded: {error}"))
}

fn claim(packet: &KeyPacket, challenge: &str) -> NeverStarted {
    NeverStarted {
        binding: packet.binding.clone(),
        key_id: packet.key_id.clone(),
        challenge: challenge.to_string(),
    }
}

// WHY: the caller holds the owner lock for all three steps. The question is recorded before it leaves,
// and asking again repeats it, so an answer that is already on its way still counts.
pub fn ask_back(home: &Path) -> Result<RetireOrder, String> {
    let mut record = read_record(home)?.ok_or("This installation is not moving")?;
    let MovePhase::Released {
        packet,
        way_back,
        other_side,
        ..
    } = &mut record.state
    else {
        return Err(
            "This installation has not released its key, so there is nothing to take back. A move that has not released its key is abandoned instead"
                .into(),
        );
    };
    if *other_side == OtherSide::Started {
        return Err("This installation has already started on the other machine, so it cannot come back this way: what it did since would be lost".into());
    }
    let packet = packet.as_ref().clone();
    if let Some(challenge) = way_back {
        return Ok(RetireOrder {
            claim: claim(&packet, challenge),
            packet,
        });
    }
    let claim = NeverStarted::challenge(packet.binding.clone(), packet.key_id.clone());
    *way_back = Some(claim.challenge.clone());
    write(home, &record)?;
    Ok(RetireOrder { claim, packet })
}

const STARTED: &str = "This installation has already started here, so it cannot go back this way: what it did since would be lost";

const IN_PLACE: &str = "The installation has already taken its place on this machine, so the return can no longer be undone. Start Cairn here instead";

fn held_before(record: &MoveRecord, key_id: &str) -> bool {
    matches!(&record.return_trip, Some(ReturnTrip::Arriving { held_key: Some(held), .. }) if held == key_id)
}

fn never_started_here(home: &Path, record: &MoveRecord) -> Result<(BoxOffer, MoveBinding), String> {
    match &record.state {
        MovePhase::Installed { .. }
            if matches!(record.return_trip, Some(ReturnTrip::Arriving { .. }))
                && !record.waits_elsewhere(home) =>
        {
            Err(IN_PLACE.into())
        }
        MovePhase::Installed { offer, binding } => Ok((offer.clone(), binding.clone())),
        MovePhase::Incoming { clearing: true, .. } => Err(BEING_CLEARED.into()),
        MovePhase::Incoming {
            offer: Some(offer),
            restored: Some(copy),
            ..
        } => Ok((
            offer.clone(),
            MoveBinding {
                move_id: record.move_id.clone(),
                installation_id: copy.installation_id.clone(),
                instance_id: copy.instance_id.clone(),
            },
        )),
        MovePhase::Arrived => Err(STARTED.into()),
        _ => Err(format!(
            "{} holds no installation to retire",
            home.display()
        )),
    }
}

// WHY: the answer is recorded first, and from then on this home never starts. Only then are the keys
// destroyed, and only after that does the answer leave. A stop anywhere is finished by asking again.
pub async fn retire(
    home: &Path,
    db: &LocalDb,
    order: &RetireOrder,
    custody: &dyn KeyCustody,
    one_use: &OneUseKey<'_>,
) -> Result<Retired, String> {
    let RetireOrder { claim, packet } = order;
    let mut record =
        read_record(home)?.ok_or_else(|| format!("{} takes part in no move", home.display()))?;
    if record.move_id != claim.binding.move_id {
        return Err(format!(
            "{} takes part in move {}, not move {}",
            home.display(),
            record.move_id,
            claim.binding.move_id
        ));
    }
    if packet.binding != claim.binding || packet.key_id != claim.key_id {
        return Err("The question and the key packet that came with it do not match".into());
    }
    let mut copy = match &record.state {
        MovePhase::Retired { copy: Some(copy) } => {
            if copy.binding != claim.binding
                || copy.key_id != claim.key_id
                || copy.challenge != claim.challenge
                || copy.recipient_fingerprint != packet.recipient_fingerprint
            {
                return Err("This home has already answered a different question, so nothing was changed. Ask again with the first one".into());
            }
            copy.as_ref().clone()
        }
        _ => {
            let (offer, binding) = never_started_here(home, &record)?;
            // WHY: the record alone is a file that an older copy can replace, so the history has to
            // agree with it.
            if has(db, &record.move_id, MoveAct::Started).await? {
                return Err(STARTED.into());
            }
            if binding != claim.binding {
                return Err("The question is about another installation than the one here".into());
            }
            let recipient_fingerprint = RecipientPublicKey::parse(&offer.recipient_key)
                .map_err(|refusal| refusal.to_string())?
                .fingerprint();
            if packet.recipient_fingerprint != recipient_fingerprint {
                return Err("The key packet is addressed to another machine's key".into());
            }
            let pending = one_use.held.map(|key| (key, packet));
            let copy = RetiredCopy {
                answer: answer_never_started(custody, pending, claim)
                    .map_err(|refusal| refusal.to_string())?,
                binding,
                key_id: claim.key_id.clone(),
                challenge: claim.challenge.clone(),
                recipient_fingerprint,
                settled: false,
                data_key_kept: held_before(&record, &claim.key_id),
            };
            record.state = MovePhase::Retired {
                copy: Some(Box::new(copy.clone())),
            };
            record.since_ms = now_ms();
            write(home, &record)?;
            copy
        }
    };
    if !copy.settled {
        // WHY: a key this machine held before the move, or one for some other store, was never this
        // move's to destroy.
        if !copy.data_key_kept {
            match destroy_moved_key(custody, &copy.key_id) {
                Ok(()) | Err(HandoffRefusal::AnotherKeyHeld) => {}
                Err(refusal) => return Err(refusal.to_string()),
            }
        }
        (one_use.destroy)(&copy.recipient_fingerprint)?;
        if !has(db, &record.move_id, MoveAct::Retired).await? {
            journal(
                db,
                &record.move_id,
                &copy.binding.installation_id,
                MoveAct::Retired,
                serde_json::json!({ "keyId": copy.key_id, "dataKeyKept": copy.data_key_kept }),
            )
            .await?;
        }
        copy.settled = true;
        record.state = MovePhase::Retired {
            copy: Some(Box::new(copy.clone())),
        };
        write(home, &record)?;
    }
    Ok(Retired {
        move_id: record.move_id,
        answer: copy.answer,
    })
}

// WHY: the journal row comes before the record. A stop between them leaves a home that still refuses
// to start and is finished by lifting again.
pub async fn lift(
    home: &Path,
    db: &LocalDb,
    custody: &dyn KeyCustody,
    retired: &Retired,
) -> Result<(), String> {
    let mut record = read_record(home)?.ok_or("This installation is not moving")?;
    if record.move_id != retired.move_id {
        return Err(format!(
            "The answer is for move {}, not move {}",
            retired.move_id, record.move_id
        ));
    }
    let (packet, challenge) = match &record.state {
        MovePhase::Abandoned => return Ok(()),
        MovePhase::Released {
            packet,
            way_back: Some(challenge),
            other_side: OtherSide::Unknown | OtherSide::Installed,
            ..
        } => (packet, challenge),
        _ => return Err("This installation did not ask to go back".into()),
    };
    let claim = claim(packet, challenge);
    if !never_started_is_proved(custody, &claim, &retired.answer)
        .map_err(|refusal| refusal.to_string())?
    {
        return Err("The answer does not prove that the installation never started on the other machine, so it stays closed here".into());
    }
    if !has(db, &record.move_id, MoveAct::Lifted).await? {
        let installation = &claim.binding.installation_id;
        let lifted = event(
            &record.move_id,
            installation,
            MoveAct::Lifted,
            serde_json::json!({}),
        )?;
        let runner = installation.clone();
        db.write(move |conn| {
            let (runner, lifted) = (runner.clone(), lifted.clone());
            Box::pin(async move {
                remote_client::retire_reservations_conn(conn, &runner).await?;
                installation_moves::record_conn(conn, &lifted).await
            })
        })
        .await
        .map_err(|error| format!("The move was not taken back: {error}"))?;
    }
    // WHY: a release that stopped early can leave its copy. The next ordinary start empties that folder
    // too, so a failure here does not hold the installation back.
    if let Err(error) = remove_copy(home) {
        log::warn!("The exported copy was not removed yet: {error}");
    }
    record.state = MovePhase::Abandoned;
    record.since_ms = now_ms();
    write(home, &record)
}

pub(super) async fn has(db: &LocalDb, move_id: &str, act: MoveAct) -> Result<bool, String> {
    Ok(installation_moves::list(db, move_id)
        .await
        .map_err(|error| error.to_string())?
        .iter()
        .any(|event| event.act == act))
}
