use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_secret_store::{Family, Locator, Provenance, Scope, SlotKind, SlotValue, SlotWrite, Via};
use zeroize::Zeroizing;

use crate::security::broker::{store as slots, CredentialSource};

const VALUE: &str = "value";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppSecret {
    PrivateKey,
    Webhook,
}

impl AppSecret {
    fn field(self) -> &'static str {
        match self {
            Self::PrivateKey => "private-key",
            Self::Webhook => "webhook-secret",
        }
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::PrivateKey => "GitHub App private key",
            Self::Webhook => "GitHub App webhook secret",
        }
    }
}

pub(crate) fn locator(app_id: i64, secret: AppSecret) -> Result<Locator, String> {
    Locator::new(
        Family::GithubApp,
        Scope::Workspace,
        app_id.to_string(),
        secret.field(),
    )
    .map_err(|error| error.to_string())
}

pub(crate) fn slot(
    app_id: i64,
    secret: AppSecret,
    value: Zeroizing<String>,
    provenance: Provenance,
) -> Result<SlotWrite, String> {
    Ok(SlotWrite {
        locator: locator(app_id, secret)?,
        kind: SlotKind::Secret,
        label: secret.label().into(),
        provenance,
        audience: None,
        value: SlotValue::single(VALUE, value),
    })
}

pub fn store_app_secret(app_id: i64, secret: AppSecret, value: &str) -> Result<(), String> {
    let write = slot(
        app_id,
        secret,
        Zeroizing::new(value.to_string()),
        slots::from_this_machine(Via::Request)?,
    )?;
    slots::put(&CredentialSource::GitHubApp { app_id }, write, &[])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

// WHY: `Err` is a store that cannot answer yet; `Ok(None)` is a value that needs re-entry.
pub(crate) fn read_app_secret(
    app_id: i64,
    secret: AppSecret,
) -> Result<Option<Zeroizing<String>>, String> {
    let values = slots::read_named(
        &locator(app_id, secret)?,
        &[VALUE],
        &|_| CredentialSource::GitHubApp { app_id },
        "github app credential",
    )
    .map_err(|error| format!("The {} cannot be read now: {error}", secret.label()))?;
    Ok(values
        .and_then(|mut values| values.remove(VALUE))
        .map(|value| Zeroizing::new(value.expose().to_owned()))
        .filter(|value| !value.is_empty()))
}

fn forget_apps_except(keep: Option<i64>) -> Result<(), String> {
    let keep = keep.map(|app_id| app_id.to_string());
    for meta in
        slots::list(Family::GithubApp, &Scope::Workspace).map_err(|error| error.to_string())?
    {
        if Some(&meta.locator.owner) != keep.as_ref() {
            slots::delete(&meta.locator, &[]).map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

pub struct ConnectedApp {
    pub app_id: i64,
    pub app_name: String,
    pub app_slug: String,
    pub private_key: Zeroizing<String>,
    pub webhook_secret: Zeroizing<String>,
}

pub async fn connect_app(db: &LocalDb, app: ConnectedApp) -> Result<(), String> {
    store_app_secret(app.app_id, AppSecret::PrivateKey, &app.private_key)?;
    store_app_secret(app.app_id, AppSecret::Webhook, &app.webhook_secret)?;
    let app_id = app.app_id;
    update_github_credentials(db, |stored| {
        stored.app_id = Some(app.app_id);
        stored.app_name = Some(app.app_name);
        stored.app_slug = Some(app.app_slug);
    })
    .await?;
    forget_columns(db).await?;
    forget_apps_except(Some(app_id))
        .unwrap_or_else(|error| log::warn!("an earlier GitHub App's keys remain stored: {error}"));
    Ok(())
}

pub async fn disconnect_app(db: &LocalDb) -> Result<(), String> {
    forget_apps_except(None)?;
    update_github_credentials(db, |creds| {
        creds.app_id = None;
        creds.app_name = None;
        creds.app_slug = None;
        creds.installation_id = None;
    })
    .await?;
    forget_columns(db).await
}

// WHY: an original the migration could not open stays in its column; once the operator replaces or
// removes the App it belongs to nothing, and would be read as the new App's.
async fn forget_columns(db: &LocalDb) -> Result<(), String> {
    db.execute(
        "UPDATE github_app SET private_key = NULL, webhook_secret = NULL
          WHERE id = 'default' AND (private_key IS NOT NULL OR webhook_secret IS NOT NULL)",
        (),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Default)]
pub struct GitHubCredentials {
    pub app_id: Option<i64>,
    pub app_name: Option<String>,
    pub app_slug: Option<String>,
    pub installation_id: Option<i64>,
    pub relay_unmapped_mention_count: i64,
    pub relay_last_unmapped_event_id: Option<String>,
    pub relay_last_unmapped_repository: Option<String>,
    pub relay_last_unmapped_at: Option<String>,
}

impl GitHubCredentials {
    // WHY: a key that merely cannot be read yet still counts, because this decides whether the
    // operator is offered a new App.
    pub fn app_authorized(&self) -> bool {
        self.app_id.is_some_and(|app_id| {
            !matches!(
                locator(app_id, AppSecret::PrivateKey)
                    .and_then(|at| slots::readable(&at).map_err(|error| error.to_string())),
                Ok(false)
            )
        })
    }
}

pub async fn get_github_credentials(db: &LocalDb) -> Result<GitHubCredentials, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT app_id, app_name, app_slug, installation_id,
                            relay_unmapped_mention_count, relay_last_unmapped_event_id,
                            relay_last_unmapped_repository, relay_last_unmapped_at
                     FROM github_app
                     WHERE id = 'default'",
                    (),
                )
                .await?;

            let Some(row) = rows.next().await? else {
                return Ok(GitHubCredentials::default());
            };

            Ok(GitHubCredentials {
                app_id: row.opt_i64(0)?,
                app_name: row.opt_text(1)?,
                app_slug: row.opt_text(2)?,
                installation_id: row.opt_i64(3)?,
                relay_unmapped_mention_count: row.opt_i64(4)?.unwrap_or(0),
                relay_last_unmapped_event_id: row.opt_text(5)?,
                relay_last_unmapped_repository: row.opt_text(6)?,
                relay_last_unmapped_at: row.opt_text(7)?,
            })
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub async fn update_github_credentials<F>(db: &LocalDb, update_fn: F) -> Result<(), String>
where
    F: FnOnce(&mut GitHubCredentials),
{
    let mut creds = get_github_credentials(db).await?;
    update_fn(&mut creds);

    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let creds = creds.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO github_app (
                    id, app_id, app_name, app_slug, installation_id, created_at, updated_at,
                    relay_unmapped_mention_count, relay_last_unmapped_event_id,
                    relay_last_unmapped_repository, relay_last_unmapped_at
                 )
                 VALUES ('default', ?1, ?2, ?3, ?4, ?5, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(id) DO UPDATE SET
                    app_id = excluded.app_id,
                    app_name = excluded.app_name,
                    app_slug = excluded.app_slug,
                    installation_id = excluded.installation_id,
                    updated_at = excluded.updated_at,
                    relay_unmapped_mention_count = excluded.relay_unmapped_mention_count,
                    relay_last_unmapped_event_id = excluded.relay_last_unmapped_event_id,
                    relay_last_unmapped_repository = excluded.relay_last_unmapped_repository,
                    relay_last_unmapped_at = excluded.relay_last_unmapped_at",
                params![
                    creds.app_id,
                    creds.app_name,
                    creds.app_slug,
                    creds.installation_id,
                    now,
                    creds.relay_unmapped_mention_count,
                    creds.relay_last_unmapped_event_id,
                    creds.relay_last_unmapped_repository,
                    creds.relay_last_unmapped_at,
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub async fn get_installation_for_owner(db: &LocalDb, owner: &str) -> Result<Option<i64>, String> {
    let owner = owner.to_string();
    db.read(|conn| {
        let owner = owner.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT installation_id
                     FROM github_installations
                     WHERE account_login = ?1",
                    params![owner.as_str()],
                )
                .await?;
            cairn_core_base::storage::next_i64(&mut rows, 0).await
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) async fn app_signing_key(db: &LocalDb) -> Result<(i64, Zeroizing<String>), String> {
    let creds = get_github_credentials(db).await?;
    let app_id = creds.app_id.ok_or("GitHub App ID not configured")?;
    let private_key = read_app_secret(app_id, AppSecret::PrivateKey)?.ok_or(
        "The GitHub App's private key cannot be read, so it needs replacing: reconnect GitHub in Settings",
    )?;
    Ok((app_id, private_key))
}

pub async fn installation_identity(db: &LocalDb, owner: &str) -> Result<(i64, i64), String> {
    let creds = get_github_credentials(db).await?;
    let app_id = creds.app_id.ok_or("GitHub App ID not configured")?;
    let installation_id = get_installation_for_owner(db, owner)
        .await?
        .or(creds.installation_id)
        .ok_or_else(|| {
            format!(
                "GitHub App not installed for '{}'. Install the app on this account/org.",
                owner
            )
        })?;
    Ok((app_id, installation_id))
}

pub fn get_owner_repo(repo_path: &str) -> Result<(String, String), String> {
    let remote_url = super::api::get_repo_remote(repo_path)?;
    cairn_core_base::projects::remote::parse_repo_from_url(&remote_url)
}

// WHY: Post-effect reconciliation can run after the original checkout has been removed.
pub fn get_owner_repo_for_pr(pr_url: &str, repo_path: &str) -> Result<(String, String), String> {
    let path = pr_url
        .strip_prefix("https://github.com/")
        .or_else(|| pr_url.strip_prefix("http://github.com/"));
    if let Some(path) = path {
        let mut segments = path.split('/');
        if let (Some(owner), Some(repo), Some("pull"), Some(_)) = (
            segments.next(),
            segments.next(),
            segments.next(),
            segments.next(),
        ) {
            if !owner.is_empty() && !repo.is_empty() {
                return Ok((owner.to_string(), repo.to_string()));
            }
        }
    }
    get_owner_repo(repo_path)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub async fn connect(db: &LocalDb, app_id: i64, private_key: &str, installation_id: i64) {
        crate::security::secret_store::open_for_test();
        store_app_secret(app_id, AppSecret::PrivateKey, private_key).unwrap();
        update_github_credentials(db, |creds| {
            creds.app_id = Some(app_id);
            creds.installation_id = Some(installation_id);
        })
        .await
        .unwrap();
    }

    pub fn forget(app_id: i64, secret: AppSecret) {
        slots::delete(&locator(app_id, secret).unwrap(), &[]).unwrap();
    }

    pub fn read(app_id: i64, secret: AppSecret) -> Option<String> {
        read_app_secret(app_id, secret)
            .unwrap()
            .map(|value| value.to_string())
    }
}

#[cfg(test)]
mod owner_repo_tests {
    use super::get_owner_repo_for_pr;

    #[test]
    fn durable_pr_url_does_not_require_a_checkout_remote() {
        let resolved = get_owner_repo_for_pr(
            "https://github.com/cairn-dev/cairn/pull/3771",
            "/checkout/that/does/not/exist",
        );
        assert_eq!(resolved.unwrap(), ("cairn-dev".into(), "cairn".into()));
    }
}

#[cfg(test)]
mod tests {
    use super::{store_app_secret, AppSecret, GitHubCredentials};

    #[test]
    fn app_configuration_and_installation_do_not_prove_authorization() {
        crate::security::secret_store::open_for_test();
        let mut credentials = GitHubCredentials {
            app_id: Some(7_100_001),
            installation_id: Some(2),
            ..GitHubCredentials::default()
        };
        assert!(!credentials.app_authorized());

        store_app_secret(7_100_001, AppSecret::PrivateKey, "test key").unwrap();
        assert!(credentials.app_authorized());

        credentials.app_id = None;
        assert!(!credentials.app_authorized());
    }
}
