use std::sync::Arc;

use super::AccountManager;
use crate::notifications::{Hold, HoldSource};

pub struct AccountSignInNotice(pub Arc<AccountManager>);

impl HoldSource for AccountSignInNotice {
    fn name(&self) -> &'static str {
        "cairn_account"
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        let account = self.0.get_connection().unwrap_or_else(|error| {
            log::warn!("whether the Cairn account needs signing in is unknown: {error}");
            None
        });
        account
            .and_then(|account| account.sign_in_required_at)
            .map(|asked_at| Hold {
                id: format!("sign-in:{asked_at}"),
                project_id: None,
                reason: "Your Cairn account's sign-in expired".into(),
                expected_release: None,
                override_label: Some("Open account".into()),
                source_uri: None,
                opened_at: asked_at,
                released_at: None,
            })
            .into_iter()
            .collect()
    }
}
