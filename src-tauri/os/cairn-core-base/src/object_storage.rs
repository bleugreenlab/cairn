//! The address, key shape, and result of a configured object backend.

use cairn_common::secret_slot::HttpOrigin;
use cairn_config::storage::{StorageBackendSettings, StorageSettings};
use cairn_storage::s3::{S3Backend, S3Options};
use std::sync::Arc;

/// Where a storage backend sends its S3 requests: the endpoint, bucket
/// and region its configuration names, and whether the bucket rides in
/// the path or the host.
pub struct S3Target {
    pub endpoint: url::Url,
    pub bucket: String,
    pub region: String,
    pub path_style: bool,
}

/// The one origin a storage backend's requests go to: the endpoint's for
/// path-style buckets, the bucket's own host under it for virtual-hosted
/// ones. Each is a different audience; neither covers the other.
pub fn s3_origin(target: &S3Target) -> Result<HttpOrigin, String> {
    let mut url = target.endpoint.clone();
    if !target.path_style {
        let host = url
            .host_str()
            .ok_or("the storage endpoint names no host")?
            .to_string();
        url.set_host(Some(&format!("{}.{host}", target.bucket)))
            .map_err(|_| "the storage bucket does not make a host name".to_string())?;
    }
    HttpOrigin::of_url(url.as_str())
        .map_err(|_| "the storage endpoint is not an http(s) origin".to_string())
}

/// Where `settings` send S3 requests, or `None` for local storage.
pub fn s3_target(settings: &StorageSettings) -> Result<Option<S3Target>, String> {
    let StorageBackendSettings::S3 {
        endpoint,
        region,
        bucket,
        path_style,
        ..
    } = &settings.backend
    else {
        return Ok(None);
    };
    Ok(Some(S3Target {
        endpoint: url::Url::parse(endpoint)
            .map_err(|_| "invalid storage.backend.endpoint".to_string())?,
        bucket: bucket.clone(),
        region: region.clone(),
        path_style: *path_style,
    }))
}

/// The origin the configured backend's requests actually go to, which is the
/// audience its slot must be granted for: the endpoint's for path-style
/// buckets, the bucket's own host for virtual-hosted ones.
pub fn request_origin(settings: &StorageSettings) -> Result<Option<String>, String> {
    s3_target(settings)?
        .map(|target| s3_origin(&target).map(|origin| origin.to_string()))
        .transpose()
}

/// The S3 backend `settings` configure, or `None` for local storage. Nothing
/// is looked up, granted or unsealed until a request is signed.
/// The configured S3 backend's bucket and normalized key prefix (`""` or
/// `"a/b/"`), or `None` for local storage.
pub fn s3_bucket_prefix(settings: &StorageSettings) -> Result<Option<(String, String)>, String> {
    let StorageBackendSettings::S3 { bucket, prefix, .. } = &settings.backend else {
        return Ok(None);
    };
    let prefix = cairn_storage::keys::normalize_prefix(prefix.as_deref().unwrap_or(""))
        .map_err(|_| "invalid storage.backend.prefix".to_string())?;
    Ok(Some((bucket.clone(), prefix)))
}

pub fn signed_s3_backend(
    target: S3Target,
    signer: Arc<dyn cairn_storage::signing::S3RequestSigner>,
) -> Result<S3Backend, String> {
    S3Backend::new(
        target.endpoint,
        target.bucket,
        target.region,
        target.path_style,
        signer,
        S3Options::default(),
    )
    .map_err(|error| error.to_string())
}

/// What a configured backend check found: where the backend points and whether one listing
/// page came back. Carries no key, header or object name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendCheck {
    pub backend: &'static str,
    pub origin: Option<String>,
    pub bucket: Option<String>,
    pub listed: usize,
    pub truncated: bool,
    /// The file archive's drain into the bucket, once it has run.
    pub migration: Option<crate::archival::remote_migration::MigrationStatus>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(path_style: bool) -> StorageSettings {
        serde_json::from_value(serde_json::json!({"backend": {
            "kind": "s3", "endpoint": "http://s3.bglab.lan:9000", "region": "bglab",
            "bucket": "cairn", "pathStyle": path_style,
            "credentials": {"slot": "s3.cairn"}
        }}))
        .unwrap()
    }

    /// The check reports the origin requests are sent to, which for a
    /// virtual-hosted bucket is the bucket's own host, not the endpoint.
    #[test]
    fn the_reported_origin_is_where_requests_go() {
        assert_eq!(
            request_origin(&settings(true)).unwrap().as_deref(),
            Some("http://s3.bglab.lan:9000")
        );
        assert_eq!(
            request_origin(&settings(false)).unwrap().as_deref(),
            Some("http://cairn.s3.bglab.lan:9000")
        );
        assert_eq!(request_origin(&StorageSettings::default()).unwrap(), None);
    }
}
