use super::*;

fn read(
    store: &dyn SecretBackend,
    slot: &SecretRef,
    access: CredentialAccess,
) -> Result<Option<String>, Unavailable> {
    Ok(store
        .unseal_slot_with_access(&BrokerKey::new(), slot, access)?
        .map(|unsealed| unsealed.value.field("value").unwrap().to_string()))
}

struct Sealed {
    _home: tempfile::TempDir,
    custody: Arc<MemoryCustody>,
    store: SealedFileStore,
    slot: SecretRef,
}

fn sealed() -> Sealed {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let store = ready(home.path(), custody.clone());
    let slot = store
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap()
        .slot_ref;
    Sealed {
        _home: home,
        custody,
        store,
        slot,
    }
}

#[test]
fn a_store_closed_after_the_check_refuses_a_no_prompt_read_and_asks_only_when_allowed() {
    let Sealed {
        _home,
        custody,
        store,
        slot,
    } = sealed();
    store.open_without_prompting().unwrap();
    store.close();
    let asked = custody.loads();

    for _ in 0..3 {
        assert!(read(&store, &slot, CredentialAccess::NoPrompt).is_err());
    }
    assert!(!store.is_reading_key());
    assert_eq!(custody.loads(), asked, "a no-prompt read never asks");
    assert!(matches!(store.state(), StoreState::Locked(_)));

    assert_eq!(
        read(&store, &slot, CredentialAccess::PromptAllowed)
            .unwrap()
            .as_deref(),
        Some(VALUE)
    );
    assert_eq!(custody.loads(), asked + 1);

    store.close();
    assert_eq!(plaintext(&store, &slot).unwrap().as_deref(), Some(VALUE));
    assert_eq!(custody.loads(), asked + 2, "unseal_slot may still ask");
}

#[test]
fn a_no_prompt_lookup_never_asks_and_tells_a_closed_store_from_a_missing_slot() {
    let Sealed {
        _home,
        custody,
        store,
        slot,
    } = sealed();
    let held = locator("linear", "KEY");
    let missing = locator("linear", "OTHER");
    let find = |at: &Locator, access| {
        store
            .lookup_with_access(at, access)
            .map(|found| found.map(|meta| meta.slot_ref))
    };
    let asked = custody.loads();
    assert_eq!(
        find(&held, CredentialAccess::NoPrompt).unwrap(),
        Some(slot.clone())
    );
    assert_eq!(find(&missing, CredentialAccess::NoPrompt).unwrap(), None);

    store.close();
    for at in [&held, &missing] {
        assert!(find(at, CredentialAccess::NoPrompt).is_err());
    }
    assert!(!store.is_reading_key());
    assert_eq!(custody.loads(), asked);

    assert_eq!(
        find(&held, CredentialAccess::PromptAllowed).unwrap(),
        Some(slot)
    );
    assert_eq!(custody.loads(), asked + 1);
}

#[test]
fn an_open_store_answers_a_no_prompt_read_without_loading_its_key() {
    let Sealed {
        _home,
        custody,
        store,
        slot,
    } = sealed();
    let asked = custody.loads();
    assert_eq!(
        read(&store, &slot, CredentialAccess::NoPrompt)
            .unwrap()
            .as_deref(),
        Some(VALUE)
    );
    assert!(store.delete(&locator("linear", "KEY"), &[]).unwrap());
    assert_eq!(
        read(&store, &slot, CredentialAccess::NoPrompt).unwrap(),
        None,
        "a missing slot is an answer, not an unavailable store"
    );
    assert_eq!(custody.loads(), asked);
}

#[test]
fn a_no_prompt_read_does_not_wait_on_a_prompt_already_showing() {
    let home = tempfile::tempdir().unwrap();
    let custody = Arc::new(MemoryCustody::new());
    let slot = ready(home.path(), custody.clone())
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap()
        .slot_ref;
    custody.stall();
    let store = SealedFileStore::open(home.path(), custody.clone(), QUICK);
    let asked = custody.loads();
    assert!(store.is_reading_key());
    assert!(read(&store, &slot, CredentialAccess::NoPrompt).is_err());
    assert!(store.is_reading_key(), "the prompt is still unanswered");
    assert_eq!(custody.loads(), asked);

    custody.release();
    until(|| !store.is_reading_key());
    assert_eq!(
        read(&store, &slot, CredentialAccess::NoPrompt)
            .unwrap()
            .as_deref(),
        Some(VALUE)
    );
    assert_eq!(custody.loads(), asked);
}

#[cfg(unix)]
#[test]
fn a_no_prompt_read_opens_a_closed_store_from_its_key_file() {
    use crate::custody::adopting::AdoptingKeyFile;
    use crate::custody::KeyFileCustody;

    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let key = root.path().join("key/data.key");
    let keychain = Arc::new(MemoryCustody::holding(Dek::generate()));
    let slot = ready(&home, Arc::new(KeyFileCustody::new(key.clone())))
        .put(write(locator("linear", "KEY"), VALUE), &[])
        .unwrap()
        .slot_ref;
    let store = ready(
        &home,
        Arc::new(AdoptingKeyFile::new(
            KeyFileCustody::new(key),
            keychain.clone(),
        )),
    );
    store.close();
    let asked = keychain.loads();
    assert_eq!(
        read(&store, &slot, CredentialAccess::NoPrompt)
            .unwrap()
            .as_deref(),
        Some(VALUE)
    );
    assert_eq!(store.state(), StoreState::Ready);
    assert_eq!(keychain.loads(), asked, "the keychain is never asked");
}
