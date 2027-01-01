use std::time::Duration;

use cairn_common::identity::{Address, AppearanceSnapshot, AppearanceTransport};
use cairn_core_base::account::device_enrollment::remote_client;
use cairn_core_base::storage::RowExt;
use cairn_models::subscription::PendingSignIn;

use super::Orchestrator;

const DEVICE_GONE: &str =
    "The device that started this sign-in no longer has access to Cairn, so nothing was stored.";
const STILL_OPEN_EVERY: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInOrigin {
    pub device: Option<String>,
    pub from_request: bool,
}

// WHY: the device's removal waits until this is dropped, so it is kept until the login is stored.
#[must_use]
pub struct DeviceAccess {
    _held: tokio::sync::OwnedRwLockReadGuard<()>,
}

pub fn device_of(appearance: &AppearanceSnapshot) -> Option<&str> {
    let evidence = appearance.evidence();
    match &evidence.address {
        Address::Device { enrollment_id }
            if evidence.transport == AppearanceTransport::RemoteClient =>
        {
            Some(enrollment_id)
        }
        _ => None,
    }
}

impl Orchestrator {
    pub async fn sign_in_origin(&self, sign_in_ref: &str) -> Result<Option<SignInOrigin>, String> {
        let started = self
            .db
            .local
            .query_opt(
                "SELECT appearance_json, authorization_event_id FROM account_credential_events
                 WHERE sign_in_ref = ?1 AND kind = 'sign_in_started'",
                (sign_in_ref.to_owned(),),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|error| format!("could not read who started the sign-in: {error}"))?;
        let Some((appearance, authorization)) = started else {
            return Ok(None);
        };
        let appearance = appearance
            .map(|json| serde_json::from_str::<AppearanceSnapshot>(&json))
            .transpose()
            .map_err(|error| format!("could not read who started the sign-in: {error}"))?;
        Ok(Some(SignInOrigin {
            device: appearance
                .as_ref()
                .and_then(device_of)
                .map(ToString::to_string),
            from_request: authorization.is_some(),
        }))
    }

    // WHY: a sign-in started for a request card is finished on that card.
    pub async fn open_sign_ins_of_device(
        &self,
        enrollment_id: &str,
    ) -> Result<Vec<PendingSignIn>, String> {
        let mut own = Vec::new();
        for pending in self.pending_provider_sign_ins() {
            let origin = self.sign_in_origin(&pending.sign_in_ref).await?;
            if origin.is_some_and(|origin| {
                !origin.from_request && origin.device.as_deref() == Some(enrollment_id)
            }) {
                own.push(pending);
            }
        }
        Ok(own)
    }

    pub async fn device_may_finish(&self, enrollment_id: &str) -> Result<DeviceAccess, String> {
        let held = self.db.local.hold_remote_client_access().await;
        let runner = self.anon_device_manager.device_id();
        match remote_client::is_enrolled(&self.db.local, &runner, enrollment_id).await {
            Ok(true) => Ok(DeviceAccess { _held: held }),
            Ok(false) => Err(DEVICE_GONE.to_string()),
            Err(error) => Err(format!(
                "Cairn could not check the device that started this sign-in, so nothing was stored: {error}"
            )),
        }
    }

    pub(crate) async fn sign_in_device_may_finish(
        &self,
        sign_in_ref: &str,
    ) -> Result<Option<DeviceAccess>, String> {
        match self.sign_in_origin(sign_in_ref).await? {
            Some(SignInOrigin {
                device: Some(device),
                ..
            }) => self.device_may_finish(&device).await.map(Some),
            _ => Ok(None),
        }
    }

    pub fn end_when_device_leaves(
        &self,
        enrollment_id: String,
        is_open: impl Fn() -> bool + Send + 'static,
        end: impl FnOnce() + Send + 'static,
    ) {
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let mut changes = orch.db.local.subscribe_remote_client_changes();
            while is_open() {
                let runner = orch.anon_device_manager.device_id();
                if let Ok(false) =
                    remote_client::is_enrolled(&orch.db.local, &runner, &enrollment_id).await
                {
                    // WHY: cancelling waits for the provider's program to stop.
                    let _ = tokio::task::spawn_blocking(end).await;
                    return;
                }
                tokio::select! {
                    _ = tokio::time::sleep(STILL_OPEN_EVERY) => {}
                    changed = changes.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
        });
    }

    pub(super) fn end_sign_in_when_device_leaves(&self, sign_in_ref: &str, enrollment_id: &str) {
        let (watched, ending) = (self.clone(), self.clone());
        let (open_ref, end_ref) = (sign_in_ref.to_string(), sign_in_ref.to_string());
        self.end_when_device_leaves(
            enrollment_id.to_string(),
            move || {
                watched
                    .pending_provider_sign_ins()
                    .iter()
                    .any(|pending| pending.sign_in_ref == open_ref)
            },
            move || {
                ending.cancel_provider_sign_in(&end_ref);
            },
        );
    }
}
