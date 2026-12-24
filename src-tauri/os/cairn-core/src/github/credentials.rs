use super::crypto;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, Default)]
pub struct GitHubCredentials {
    pub app_id: Option<i64>,
    pub app_name: Option<String>,
    pub app_slug: Option<String>,
    pub private_key: Option<String>,
    pub webhook_secret: Option<String>,
    pub installation_id: Option<i64>,
    pub relay_unmapped_mention_count: i64,
    pub relay_last_unmapped_event_id: Option<String>,
    pub relay_last_unmapped_repository: Option<String>,
    pub relay_last_unmapped_at: Option<String>,
}

impl GitHubCredentials {
    pub fn app_authorized(&self) -> bool {
        self.app_id.is_some() && self.private_key.is_some()
    }
}

pub async fn get_github_credentials(db: &LocalDb) -> Result<GitHubCredentials, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT app_id, app_name, app_slug, private_key, webhook_secret,
                            installation_id, relay_unmapped_mention_count,
                            relay_last_unmapped_event_id, relay_last_unmapped_repository,
                            relay_last_unmapped_at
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
                private_key: row.opt_text(3)?,
                webhook_secret: row.opt_text(4)?,
                installation_id: row.opt_i64(5)?,
                relay_unmapped_mention_count: row.opt_i64(6)?.unwrap_or(0),
                relay_last_unmapped_event_id: row.opt_text(7)?,
                relay_last_unmapped_repository: row.opt_text(8)?,
                relay_last_unmapped_at: row.opt_text(9)?,
            })
        })
    })
    .await
    .map(|mut creds| {
        decrypt_at_rest_fields(&mut creds);
        creds
    })
    .map_err(|e| e.to_string())
}

fn decrypt_at_rest_fields(creds: &mut GitHubCredentials) {
    let machine_id = crypto::get_machine_id();
    creds.private_key = decrypt_field(
        creds.private_key.take(),
        &machine_id,
        crypto::APP_PRIVATE_KEY_DOMAIN,
        "private_key",
    );
    creds.webhook_secret = decrypt_field(
        creds.webhook_secret.take(),
        &machine_id,
        crypto::WEBHOOK_SECRET_DOMAIN,
        "webhook_secret",
    );
}

fn decrypt_field(
    value: Option<String>,
    machine_id: &str,
    domain: &[u8],
    label: &str,
) -> Option<String> {
    let value = value?;
    match crypto::decrypt_at_rest(&value, machine_id, domain) {
        Ok(plaintext) => Some(plaintext),
        Err(e) => {
            log::warn!("Failed to decrypt github_app.{label}: {e}");
            None
        }
    }
}

fn encrypt_field(
    value: Option<&str>,
    machine_id: &str,
    domain: &[u8],
) -> Result<Option<String>, String> {
    value
        .map(|v| crypto::encrypt_at_rest(v, machine_id, domain))
        .transpose()
}

pub async fn update_github_credentials<F>(db: &LocalDb, update_fn: F) -> Result<(), String>
where
    F: FnOnce(&mut GitHubCredentials),
{
    let mut creds = get_github_credentials(db).await?;
    update_fn(&mut creds);

    let machine_id = crypto::get_machine_id();
    let private_key = encrypt_field(
        creds.private_key.as_deref(),
        &machine_id,
        crypto::APP_PRIVATE_KEY_DOMAIN,
    )?;
    let webhook_secret = encrypt_field(
        creds.webhook_secret.as_deref(),
        &machine_id,
        crypto::WEBHOOK_SECRET_DOMAIN,
    )?;

    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let creds = creds.clone();
        let private_key = private_key.clone();
        let webhook_secret = webhook_secret.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO github_app (
                    id, app_id, app_name, app_slug, private_key, webhook_secret,
                    installation_id, created_at, updated_at, relay_unmapped_mention_count,
                    relay_last_unmapped_event_id, relay_last_unmapped_repository,
                    relay_last_unmapped_at
                 )
                 VALUES ('default', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(id) DO UPDATE SET
                    app_id = excluded.app_id,
                    app_name = excluded.app_name,
                    app_slug = excluded.app_slug,
                    private_key = excluded.private_key,
                    webhook_secret = excluded.webhook_secret,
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
                    private_key,
                    webhook_secret,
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

pub(crate) async fn app_signing_key(
    db: &LocalDb,
) -> Result<(i64, zeroize::Zeroizing<String>), String> {
    let creds = get_github_credentials(db).await?;
    let app_id = creds.app_id.ok_or("GitHub App ID not configured")?;
    let private_key = creds
        .private_key
        .ok_or("GitHub App private key not configured")?;
    Ok((app_id, zeroize::Zeroizing::new(private_key)))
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
    use super::GitHubCredentials;

    #[test]
    fn app_configuration_and_installation_do_not_prove_authorization() {
        let mut credentials = GitHubCredentials {
            app_id: Some(1),
            installation_id: Some(2),
            ..GitHubCredentials::default()
        };
        assert!(!credentials.app_authorized());

        credentials.private_key = Some("test key".into());
        assert!(credentials.app_authorized());

        credentials.app_id = None;
        assert!(!credentials.app_authorized());
    }
}
