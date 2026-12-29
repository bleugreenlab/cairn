use std::sync::Arc;

use super::AccountManager;
use crate::notifications::{Hold, HoldSource};

pub(crate) struct AccountSignInNotice(pub(crate) Arc<AccountManager>);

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
                reason: "Your Cairn account needs signing in again".into(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::db::DbState;
    use cairn_core_base::storage::{migrated_test_db, SearchIndex};

    #[tokio::test]
    async fn the_notice_stands_only_while_the_account_needs_signing_in() {
        let local = Arc::new(migrated_test_db("account-notice.db").await);
        let search = SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap();
        let manager = AccountManager::new(
            Arc::new(DbState::new(local.clone(), Arc::new(search))),
            Arc::new(cairn_core_base::services::testing::CapturingEmitter::new()),
        );
        let notice = AccountSignInNotice(Arc::new(manager));
        assert!(notice.holds("workspace").is_empty());
        local
            .execute(
                "INSERT INTO account (user_id, email, name, device_id, connected_at, updated_at,
                                      sign_in_required_at) VALUES ('u', 'e', 'n', 'd', 1, 1, 7)",
                (),
            )
            .await
            .unwrap();
        let holds = notice.holds("workspace");
        assert_eq!(holds.len(), 1);
        assert_eq!((holds[0].opened_at, &holds[0].project_id), (7, &None));
        local
            .execute("UPDATE account SET sign_in_required_at = NULL", ())
            .await
            .unwrap();
        assert!(notice.holds("workspace").is_empty());
    }

    #[tokio::test]
    async fn dismissing_the_notice_hides_only_the_request_it_was_shown_for() {
        use crate::notifications::{
            dismiss_operator_notifications, list_operator_notifications, Dismissal,
            NotificationView, WORKSPACE_ID,
        };
        let root = tempfile::tempdir().unwrap().keep();
        let local = Arc::new(migrated_test_db("account-notice-episodes.db").await);
        let search = SearchIndex::open_or_create(root.join("search")).unwrap();
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(DbState::new(local.clone(), Arc::new(search))),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.register_hold_source(Arc::new(AccountSignInNotice(orch.account_manager.clone())));
        let asked_at = |at: Option<i64>| {
            let local = local.clone();
            async move {
                local
                    .execute("UPDATE account SET sign_in_required_at = ?1", (at,))
                    .await
                    .unwrap();
            }
        };
        let listed = || async {
            list_operator_notifications(&orch, NotificationView::Open, None)
                .await
                .unwrap()
                .into_iter()
                .map(|entry| entry.key)
                .filter(|key| key.starts_with("hold:cairn_account:"))
                .collect::<Vec<_>>()
        };
        local
            .execute(
                "INSERT INTO account (user_id, email, name, device_id, connected_at, updated_at)
                 VALUES ('u', 'e', 'n', 'd', 1, 1)",
                (),
            )
            .await
            .unwrap();

        asked_at(Some(7)).await;
        let first = listed().await;
        assert_eq!(first.len(), 1);
        dismiss_operator_notifications(
            &orch,
            &[Dismissal {
                project_id: WORKSPACE_ID.into(),
                entry_key: first[0].clone(),
            }],
        )
        .await
        .unwrap();
        assert!(listed().await.is_empty());
        asked_at(Some(7)).await;
        assert!(
            listed().await.is_empty(),
            "the same request stays dismissed"
        );

        asked_at(None).await;
        assert!(listed().await.is_empty());
        asked_at(Some(9)).await;
        let second = listed().await;
        assert_eq!(second.len(), 1, "a later request is shown");
        assert_ne!(second, first);
    }
}
