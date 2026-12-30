use super::measures::{MeasureResult, MergePatch};
use super::rebuild::{BuildChange, Containment};
use crate::runtime::{AttentionHost, BoxFuture, RecipientHost};
use cairn_common::protocol::CallbackRequest;
use cairn_db::storage::metrics::{Metric, Reading};
use cairn_db::storage::{DbResult, LocalDb, TrackedConnection, TypedRows};
use cairn_domain::DeliveryUrgency;
use std::sync::Arc;

pub trait ReadingHost: RecipientHost {
    fn insert_system_push_once<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        job_id: &'a str,
        run_id: Option<&'a str>,
        content: &'a str,
        urgency: DeliveryUrgency,
        key: &'a str,
    ) -> BoxFuture<'a, DbResult<bool>>;
    fn reading_recorded<'a>(
        &'a self,
        conn: &'a TrackedConnection,
        metric: &'a Metric,
        reading: &'a Reading,
        now: i64,
    ) -> BoxFuture<'a, DbResult<Vec<(String, DeliveryUrgency)>>>;
}

pub trait MeasurementHost: AttentionHost + ReadingHost {
    fn all_databases<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>>;
    fn project_id<'a>(
        &'a self,
        db: &'a LocalDb,
        project_key: &'a str,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn thread_id<'a>(
        &'a self,
        db: &'a LocalDb,
        project_id: &'a str,
        home: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, DbResult<Option<String>>>;
    fn containment<'a>(&'a self) -> Box<dyn Containment + 'a>;
    fn merge_patches<'a>(&'a self) -> Box<dyn MergePatch + 'a>;
    fn validate_statement(&self, source: &str, statement: &str) -> Result<(), String>;
    fn read_measure<'a>(
        &'a self,
        request: &'a CallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, MeasureResult>;
    fn read_metric_rows<'a>(
        &'a self,
        request: &'a CallbackRequest,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<TypedRows, String>>;
    fn comment_on_issue<'a>(
        &'a self,
        request: &'a CallbackRequest,
        project: &'a str,
        number: i32,
        content: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn emit_db_change(&self, change: serde_json::Value);
    fn notify_fact_log(&self);
    fn announce_build_change<'a>(
        &'a self,
        change: &'a BuildChange,
        project_id: &'a str,
        project_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>>;
}

#[derive(Clone)]
pub struct MeasurementRuntime {
    pub(crate) private_db: Arc<LocalDb>,
    pub(crate) host: Arc<dyn MeasurementHost>,
    pub(crate) readings: Arc<dyn ReadingHost>,
}

impl MeasurementRuntime {
    pub fn new<H: MeasurementHost + 'static>(private_db: Arc<LocalDb>, host: Arc<H>) -> Self {
        Self {
            private_db,
            readings: host.clone(),
            host,
        }
    }
}
