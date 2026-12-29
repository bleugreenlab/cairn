use crate::common;

use cairn_core::github::credentials::{self, AppSecret, ConnectedApp};

const PEM: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIabc\n-----END RSA PRIVATE KEY-----";

fn app(app_id: i64) -> ConnectedApp {
    ConnectedApp {
        app_id,
        app_name: "Cairn".into(),
        app_slug: "cairn".into(),
        private_key: PEM.to_string().into(),
        webhook_secret: "whsec_top_secret".to_string().into(),
    }
}

async fn stored_columns(db: &cairn_core_base::storage::LocalDb) -> Vec<Option<String>> {
    use cairn_core_base::storage::RowExt;
    db.query_opt(
        "SELECT private_key, webhook_secret FROM github_app WHERE id = 'default'",
        (),
        |row| Ok(vec![row.opt_text(0)?, row.opt_text(1)?]),
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test]
async fn github_credentials_use_owner_installation_before_default() {
    let (_temp, db) = common::migrated_db().await;

    db.execute_script(
        "
        INSERT INTO github_app(id, app_id, app_name, app_slug, installation_id)
         VALUES ('default', 42, 'Cairn', 'cairn', 100);
        INSERT INTO github_installations(
            id, account_login, account_type, installation_id, created_at, updated_at
         )
         VALUES ('inst-1', 'bleugreenlab', 'Organization', 200, 1, 1);
        ",
    )
    .await
    .unwrap();

    let creds = credentials::get_github_credentials(&db).await.unwrap();
    assert_eq!(creds.app_name.as_deref(), Some("Cairn"));

    assert_eq!(
        credentials::installation_identity(&db, "bleugreenlab")
            .await
            .unwrap(),
        (42, 200)
    );
    assert_eq!(
        credentials::installation_identity(&db, "fallback-owner")
            .await
            .unwrap(),
        (42, 100)
    );
}

#[tokio::test]
async fn github_credentials_report_missing_required_fields() {
    let (_temp, db) = common::migrated_db().await;
    db.execute(
        "INSERT INTO github_app(id, installation_id) VALUES ('default', 1)",
        (),
    )
    .await
    .unwrap();
    credentials::installation_identity(&db, "owner")
        .await
        .unwrap_err();
}

#[tokio::test]
async fn connecting_an_app_stores_its_secrets_and_replaces_the_earlier_apps() {
    cairn_core::security::secret_store::open_for_test();
    let (_temp, db) = common::migrated_db().await;
    db.execute(
        "INSERT INTO github_app(id, app_id, private_key, webhook_secret)
         VALUES ('default', 41, 'unopenable', 'unopenable')",
        (),
    )
    .await
    .unwrap();
    credentials::connect_app(&db, app(42)).await.unwrap();
    assert_eq!(stored_columns(&db).await, vec![None, None]);
    let read = credentials::testing::read;
    assert_eq!(read(42, AppSecret::PrivateKey).as_deref(), Some(PEM));
    assert_eq!(
        read(42, AppSecret::Webhook).as_deref(),
        Some("whsec_top_secret")
    );

    credentials::update_github_credentials(&db, |creds| {
        creds.relay_unmapped_mention_count += 1;
    })
    .await
    .unwrap();
    assert_eq!(read(42, AppSecret::PrivateKey).as_deref(), Some(PEM));

    credentials::connect_app(&db, app(43)).await.unwrap();
    assert_eq!(read(42, AppSecret::PrivateKey), None);
    let connected = credentials::get_github_credentials(&db).await.unwrap();
    assert_eq!(connected.app_id, Some(43));
    assert!(connected.app_authorized());

    credentials::disconnect_app(&db).await.unwrap();
    let gone = credentials::get_github_credentials(&db).await.unwrap();
    assert_eq!(gone.app_id, None);
    assert!(!gone.app_authorized());
    assert_eq!(read(43, AppSecret::PrivateKey), None);
    assert_eq!(read(43, AppSecret::Webhook), None);
}

#[tokio::test]
async fn an_unrelated_update_never_touches_a_column_that_has_not_moved() {
    let (_temp, db) = common::migrated_db().await;
    db.execute(
        "INSERT INTO github_app(id, app_id, private_key, webhook_secret)
         VALUES ('default', 7, 'for-another-machine', 'also')",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO relay_channel(id, channel_id, secret) VALUES ('default', 'ch', 'kept')",
        (),
    )
    .await
    .unwrap();
    credentials::update_github_credentials(&db, |creds| {
        creds.relay_unmapped_mention_count += 1;
    })
    .await
    .unwrap();
    cairn_core::ingress::channel::update_relay_channel(&db, |channel| {
        channel.health_state = Some("healthy".to_string());
    })
    .await
    .unwrap();
    assert_eq!(
        stored_columns(&db).await,
        vec![Some("for-another-machine".into()), Some("also".into())]
    );
    assert_eq!(
        db.query_opt_text("SELECT secret FROM relay_channel WHERE id = 'default'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("kept")
    );
}
