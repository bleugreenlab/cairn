use cairn_common::secret_slot::HttpOrigin;
use cairn_config::storage::{S3Location, StorageSettings};
use cairn_storage::s3::{S3Backend, S3Options};
use std::sync::Arc;

pub struct S3Target {
    pub endpoint: url::Url,
    pub bucket: String,
    pub region: String,
    pub path_style: bool,
}

// WHY: The credential grant covers the request origin, not the endpoint's origin when the bucket has its own host.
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

pub fn s3_target(settings: &StorageSettings) -> Result<Option<S3Target>, String> {
    settings.backend.location().map(location_target).transpose()
}

pub fn location_target(location: &S3Location) -> Result<S3Target, String> {
    Ok(S3Target {
        endpoint: url::Url::parse(&location.endpoint)
            .map_err(|_| "invalid storage endpoint".to_string())?,
        bucket: location.bucket.clone(),
        region: location.region.clone(),
        path_style: location.path_style,
    })
}

pub fn request_origin(settings: &StorageSettings) -> Result<Option<String>, String> {
    s3_target(settings)?
        .map(|target| s3_origin(&target).map(|origin| origin.to_string()))
        .transpose()
}

pub fn s3_bucket_prefix(settings: &StorageSettings) -> Result<Option<(String, String)>, String> {
    settings
        .backend
        .location()
        .map(location_bucket_prefix)
        .transpose()
}

pub fn location_bucket_prefix(location: &S3Location) -> Result<(String, String), String> {
    let prefix = cairn_storage::keys::normalize_prefix(location.prefix.as_deref().unwrap_or(""))
        .map_err(|_| "invalid storage prefix".to_string())?;
    Ok((location.bucket.clone(), prefix))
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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendCheck {
    pub backend: &'static str,
    pub origin: Option<String>,
    pub bucket: Option<String>,
    pub listed: usize,
    pub truncated: bool,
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
