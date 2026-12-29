use std::collections::{BTreeMap, BTreeSet};

use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via};
use zeroize::Zeroizing;

use super::channel::RelayChannel;
use super::seal;
use crate::security::broker::{store as slots, CredentialSource};

const VALUE: &str = "value";
const SECRET: &str = "secret";

// WHY: the relay keeps an event for at most 90 days (`api/src/lib/relay-retention.ts`), and a
// database restored from an older backup stops naming a key that events are still sealed to.
const KEEP_UNNAMED_SECS: i64 = 90 * 24 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    X25519,
    Sealing,
}

impl KeyKind {
    pub(crate) fn public_key_of(self, private: &str) -> Result<String, String> {
        match self {
            Self::X25519 => seal::public_key_for_private(private),
            Self::Sealing => seal::sealing_public_key(private),
        }
    }

    fn field(self, public_key: &str) -> Result<String, String> {
        Ok(match self {
            Self::X25519 => format!("x25519:{public_key}"),
            Self::Sealing => format!("x-wing:{}", seal::sealing_key_id_hex(public_key)?),
        })
    }
}

fn locator(channel_id: &str, field: &str) -> Result<Locator, String> {
    Locator::new(Family::Relay, Scope::Workspace, channel_id, field)
        .map_err(|error| error.to_string())
}

pub(crate) fn secret_locator(channel_id: &str) -> Result<Locator, String> {
    locator(channel_id, SECRET)
}

// WHY: a key's slot is named by its public key, so a row can never pair one key's public half with
// another's private half, whichever of the two writes a crash interrupts.
pub(crate) fn key_locator(
    channel_id: &str,
    kind: KeyKind,
    public_key: &str,
) -> Result<Locator, String> {
    locator(channel_id, &kind.field(public_key)?)
}

pub(crate) fn slot(
    locator: Locator,
    value: Zeroizing<String>,
    provenance: Provenance,
) -> SlotWrite {
    let label = if locator.field == SECRET {
        "Webhook relay channel secret"
    } else {
        "Webhook relay channel key"
    };
    SlotWrite {
        locator,
        kind: SlotKind::Secret,
        label: label.into(),
        provenance,
        audience: None,
        value: SlotValue::single(VALUE, value),
    }
}

fn source(locator: &Locator) -> CredentialSource {
    CredentialSource::SecretSlot {
        scope: "ws".into(),
        name: format!("relay-channel:{}", locator.owner),
        field: locator
            .field
            .split(':')
            .next()
            .unwrap_or_default()
            .to_string(),
    }
}

fn store(locator: Locator, value: &str) -> Result<(), String> {
    let source = source(&locator);
    let write = slot(
        locator,
        Zeroizing::new(value.to_string()),
        slots::from_this_machine(Via::Minted)?,
    );
    slots::put(&source, write, &[])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub fn store_secret(channel_id: &str, secret: &str) -> Result<(), String> {
    store(secret_locator(channel_id)?, secret)
}

pub fn store_key(
    channel_id: &str,
    kind: KeyKind,
    public_key: &str,
    private: &str,
) -> Result<(), String> {
    store(key_locator(channel_id, kind, public_key)?, private)
}

fn read(locator: &Locator) -> Result<Option<Zeroizing<String>>, String> {
    let source = source(locator);
    let values = slots::read_named(
        locator,
        &[VALUE],
        &|_| source.clone(),
        "webhook relay channel",
    )
    .map_err(|error| error.to_string())?;
    Ok(values
        .and_then(|mut values| values.remove(VALUE))
        .map(|value| Zeroizing::new(value.expose().to_owned())))
}

pub(crate) fn read_secret(channel_id: &str) -> Result<Option<Zeroizing<String>>, String> {
    read(&secret_locator(channel_id)?)
}

pub(crate) fn read_key(
    channel_id: &str,
    kind: KeyKind,
    public_key: &str,
) -> Result<Option<Zeroizing<String>>, String> {
    let Ok(locator) = key_locator(channel_id, kind, public_key) else {
        return Ok(None);
    };
    Ok(read(&locator)?.filter(|private| {
        kind.public_key_of(private)
            .is_ok_and(|derived| derived == public_key)
    }))
}

// WHY: asked before a channel is registered with the relay, because a registration whose secret
// cannot then be stored is a channel nobody can use.
pub(crate) fn check_ready() -> Result<(), String> {
    slots::list(Family::Relay, &Scope::Workspace)
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub(crate) fn forget_all() -> Result<(), String> {
    for meta in slots::list(Family::Relay, &Scope::Workspace).map_err(|error| error.to_string())? {
        slots::delete(&meta.locator, &[]).map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub async fn sweep_unnamed(db: &LocalDb) -> Result<(), String> {
    sweep_unnamed_at(db, chrono::Utc::now().timestamp()).await
}

async fn sweep_unnamed_at(db: &LocalDb, now: i64) -> Result<(), String> {
    let channel = super::channel::get_relay_channel(db).await?;
    let Some(named) = named_slots(&channel) else {
        return Ok(());
    };
    let recorded = db
        .query_opt_text(
            "SELECT unnamed_keys FROM relay_channel WHERE id = 'default'",
            (),
        )
        .await
        .map_err(|error| error.to_string())?;
    let since: BTreeMap<String, i64> = recorded
        .as_deref()
        .and_then(|recorded| serde_json::from_str(recorded).ok())
        .unwrap_or_default();
    let mut unnamed = BTreeMap::new();
    for meta in slots::list(Family::Relay, &Scope::Workspace).map_err(|error| error.to_string())? {
        let key = format!("{}/{}", meta.locator.owner, meta.locator.field);
        if named.contains(&key) {
            continue;
        }
        let first_seen = since.get(&key).copied().unwrap_or(now);
        if now - first_seen >= KEEP_UNNAMED_SECS {
            slots::delete(&meta.locator, &[]).map_err(|error| error.to_string())?;
        } else {
            unnamed.insert(key, first_seen);
        }
    }
    if unnamed == since {
        return Ok(());
    }
    let unnamed = serde_json::to_string(&unnamed).map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE relay_channel SET unnamed_keys = ?1 WHERE id = 'default'",
        params![unnamed],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

fn named_slots(channel: &RelayChannel) -> Option<BTreeSet<String>> {
    let channel_id = channel.channel_id.as_deref()?;
    let mut named = BTreeSet::from([format!("{channel_id}/{SECRET}")]);
    for (kind, public_key) in channel.named_keys() {
        if let Ok(field) = kind.field(public_key) {
            named.insert(format!("{channel_id}/{field}"));
        }
    }
    Some(named)
}

pub async fn maintain(db: std::sync::Arc<LocalDb>) {
    const EVERY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);
    const RETRY: std::time::Duration = std::time::Duration::from_secs(5 * 60);
    loop {
        let wait = match sweep_unnamed(&db).await {
            Ok(()) => EVERY,
            Err(error) => {
                log::debug!("unused relay keys were not checked: {error}");
                RETRY
            }
        };
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingress::channel::update_relay_channel;
    use cairn_core_base::storage::migrated_test_db;

    #[tokio::test]
    async fn a_key_no_row_names_is_kept_for_as_long_as_the_relay_keeps_events() {
        crate::security::secret_store::open_for_test();
        let db = migrated_test_db("relay-unnamed-keys.db").await;
        let id = "ch-unnamed-keys";
        let (named, named_private) = seal::generate_keypair();
        let (newer, newer_private) = seal::generate_keypair();
        store_secret(id, "channel-secret-for-sweeping").unwrap();
        store_key(id, KeyKind::X25519, &named, &named_private).unwrap();
        store_key(id, KeyKind::X25519, &newer, &newer_private).unwrap();
        update_relay_channel(&db, |channel| {
            channel.channel_id = Some(id.into());
            channel.public_key = Some(named.clone());
        })
        .await
        .unwrap();

        let start = 1_000_000;
        for elapsed in [0, KEEP_UNNAMED_SECS - 1] {
            sweep_unnamed_at(&db, start + elapsed).await.unwrap();
            assert!(read_key(id, KeyKind::X25519, &newer).unwrap().is_some());
        }

        update_relay_channel(&db, |channel| {
            channel.pending_public_key = Some(newer.clone())
        })
        .await
        .unwrap();
        sweep_unnamed_at(&db, start + KEEP_UNNAMED_SECS)
            .await
            .unwrap();
        update_relay_channel(&db, |channel| channel.pending_public_key = None)
            .await
            .unwrap();
        let again = start + 2 * KEEP_UNNAMED_SECS;
        sweep_unnamed_at(&db, again).await.unwrap();
        assert!(
            read_key(id, KeyKind::X25519, &newer).unwrap().is_some(),
            "being named again restarts the wait"
        );

        sweep_unnamed_at(&db, again + KEEP_UNNAMED_SECS)
            .await
            .unwrap();
        assert!(read_key(id, KeyKind::X25519, &newer).unwrap().is_none());
        assert!(read_key(id, KeyKind::X25519, &named).unwrap().is_some());
        assert!(read_secret(id).unwrap().is_some());
    }
}
