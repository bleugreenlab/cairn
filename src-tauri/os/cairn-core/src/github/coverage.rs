//! Whether Cairn's GitHub App can reach one repository.
//!
//! An installation existing for a repository's owner is not enough: an
//! installation limited to selected repositories does not cover a repository
//! added later, such as a fork the operator just created. GitHub's
//! `GET /repos/{owner}/{repo}/installation`, asked as the app, answers for
//! exactly that repository under both installation kinds.
use std::time::Duration;

use crate::security::broker::github::{app_authority, API_BASE};
use cairn_core_base::services::{HttpClient, HttpResponse};
use cairn_core_base::storage::LocalDb;

const COVERAGE_DEADLINE: Duration = Duration::from_secs(10);

/// Whether the app covers a repository, and what to do if it does not.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "status")]
pub enum Coverage {
    Covered,
    /// `install_url` is where the operator adds the repository: the owner's
    /// installation settings when one exists, otherwise a new installation.
    #[serde(rename_all = "camelCase")]
    NotCovered {
        install_url: String,
    },
    AppNotConnected,
    Unknown {
        reason: String,
    },
}

/// Read-only: one app-authenticated GET, bounded.
pub async fn repository_coverage(db: &LocalDb, http: &dyn HttpClient, full_name: &str) -> Coverage {
    let Some(name) = crate::projects::inspection::repository_full_name(full_name)
        .filter(|name| name == full_name)
    else {
        return Coverage::Unknown {
            reason: format!("`{full_name}` is not a GitHub repository name"),
        };
    };
    let Ok(app) = app_authority(db).await else {
        return Coverage::AppNotConnected;
    };
    let owner = name
        .split_once('/')
        .map_or(name.as_str(), |(owner, _)| owner);
    let installation = crate::github::credentials::get_installation_for_owner(db, owner)
        .await
        .ok()
        .flatten();
    let slug = crate::github::credentials::get_github_credentials(db)
        .await
        .ok()
        .and_then(|credentials| credentials.app_slug);
    let answer = tokio::time::timeout(
        COVERAGE_DEADLINE,
        app.get(http, &format!("{API_BASE}/repos/{name}/installation")),
    )
    .await
    .unwrap_or_else(|_| Err("GitHub did not answer in time".to_string()));
    coverage_from(answer, installation, slug.as_deref())
}

fn coverage_from(
    answer: Result<HttpResponse, String>,
    installation: Option<i64>,
    slug: Option<&str>,
) -> Coverage {
    match answer {
        Ok(response) if response.status == 200 => Coverage::Covered,
        Ok(response) if response.status == 404 => Coverage::NotCovered {
            install_url: install_url(installation, slug),
        },
        Ok(response) => Coverage::Unknown {
            reason: format!("GitHub answered {}", response.status),
        },
        Err(reason) => Coverage::Unknown { reason },
    }
}

fn install_url(installation: Option<i64>, slug: Option<&str>) -> String {
    match (installation, slug) {
        (Some(id), _) => format!("https://github.com/settings/installations/{id}"),
        (None, Some(slug)) => format!("https://github.com/apps/{slug}/installations/new"),
        (None, None) => "https://github.com/settings/installations".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(status: u16) -> Result<HttpResponse, String> {
        Ok(HttpResponse {
            status,
            ..Default::default()
        })
    }

    #[test]
    fn coverage_maps_each_answer() {
        assert_eq!(coverage_from(response(200), None, None), Coverage::Covered);
        assert_eq!(
            coverage_from(response(404), Some(42), Some("cairn-app")),
            Coverage::NotCovered {
                install_url: "https://github.com/settings/installations/42".into()
            }
        );
        assert_eq!(
            coverage_from(response(404), None, Some("cairn-app")),
            Coverage::NotCovered {
                install_url: "https://github.com/apps/cairn-app/installations/new".into()
            }
        );
        assert_eq!(
            coverage_from(response(404), None, None),
            Coverage::NotCovered {
                install_url: "https://github.com/settings/installations".into()
            }
        );
        assert_eq!(
            coverage_from(response(502), None, None),
            Coverage::Unknown {
                reason: "GitHub answered 502".into()
            }
        );
        assert_eq!(
            coverage_from(Err("offline".into()), None, None),
            Coverage::Unknown {
                reason: "offline".into()
            }
        );
    }

    /// The UI matches these tags exactly (`RepositoryCoverage` in packages/ui types).
    #[test]
    fn coverage_crosses_the_wire_as_the_ui_names_it() {
        use serde_json::json;
        for (coverage, expected) in [
            (Coverage::Covered, json!({"status": "Covered"})),
            (
                Coverage::NotCovered {
                    install_url: "https://x".into(),
                },
                json!({"status": "NotCovered", "installUrl": "https://x"}),
            ),
            (
                Coverage::AppNotConnected,
                json!({"status": "AppNotConnected"}),
            ),
            (
                Coverage::Unknown {
                    reason: "offline".into(),
                },
                json!({"status": "Unknown", "reason": "offline"}),
            ),
        ] {
            assert_eq!(serde_json::to_value(coverage).unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn an_unconnected_app_or_invalid_name_never_reaches_github() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("cairn.db"))
            .await
            .unwrap();
        let http = cairn_core_base::services::testing::TestServicesBuilder::new().build();
        assert_eq!(
            repository_coverage(&db, http.http.as_ref(), "me/repo").await,
            Coverage::AppNotConnected
        );
        assert!(matches!(
            repository_coverage(&db, http.http.as_ref(), "not a repo").await,
            Coverage::Unknown { .. }
        ));
    }
}
