use std::sync::Arc;
use std::time::Instant;

use cairn_db::storage::served_api::{self as store, ModelRequestRow, ServedApiClient};
use cairn_models::interface::relay::{RelayDoor, RelayRoute, RelayUsage};

use cairn_core::internal::orchestrator::served_api::clients;
use cairn_core_base::storage::{run_db_blocking, LocalDb};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Answered,
    Refused,
    UpstreamError,
    ClientClosed,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Refused => "refused",
            Self::UpstreamError => "upstream_error",
            Self::ClientClosed => "client_closed",
        }
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub struct RequestLedger {
    db: Arc<LocalDb>,
    row: Option<ModelRequestRow>,
    started: Instant,
}

impl RequestLedger {
    pub fn begin(
        db: Arc<LocalDb>,
        door: RelayDoor,
        client: Option<&ServedApiClient>,
        stream: bool,
        model_asked: Option<String>,
    ) -> Self {
        let ts = now_ms();
        let principal_json =
            client.and_then(|client| serde_json::to_string(&clients::principal(client)).ok());
        let appearance_json = client.and_then(|client| {
            clients::appearance(client, clients::MODELS_SERVICE, ts / 1000)
                .ok()
                .and_then(|snapshot| serde_json::to_string(&snapshot).ok())
        });
        let id = format!(
            "req_{}",
            rand::random::<[u8; 8]>()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        Self {
            db,
            row: Some(ModelRequestRow {
                id,
                ts,
                door: door.as_str().to_string(),
                client_id: client.map(|client| client.id.clone()),
                principal_json,
                appearance_json,
                model_asked,
                stream,
                outcome: Outcome::ClientClosed.as_str().to_string(),
                ..Default::default()
            }),
            started: Instant::now(),
        }
    }

    pub fn id(&self) -> &str {
        self.row.as_ref().map(|row| row.id.as_str()).unwrap_or("")
    }

    pub fn resolved(&mut self, model: &str) {
        if let Some(row) = &mut self.row {
            row.model = Some(model.to_string());
        }
    }

    pub fn routed(&mut self, route: &RelayRoute, wait_ms: i64, grant_id: Option<String>) {
        if let Some(row) = &mut self.row {
            row.provider = Some(route.backend_key.clone());
            row.account_id = route.account_id.clone();
            row.sent_model = Some(route.sent_model.clone());
            row.wait_ms = (wait_ms > 0).then_some(wait_ms);
            row.grant_id = grant_id;
        }
    }

    pub fn provider(&mut self, provider: &str) {
        if let Some(row) = &mut self.row {
            row.provider = Some(provider.to_string());
        }
    }

    pub fn status(&mut self, status: u16) {
        if let Some(row) = &mut self.row {
            row.status = i64::from(status);
        }
    }

    fn close(
        &mut self,
        outcome: Outcome,
        usage: Option<&RelayUsage>,
        detail: Option<String>,
    ) -> Option<ModelRequestRow> {
        let mut row = self.row.take()?;
        row.outcome = outcome.as_str().to_string();
        row.latency_ms = i64::try_from(self.started.elapsed().as_millis()).unwrap_or(i64::MAX);
        row.detail = detail;
        if let Some(usage) = usage {
            let count = |value: Option<u64>| value.and_then(|value| i64::try_from(value).ok());
            row.input_tokens = count(usage.input_tokens);
            row.output_tokens = count(usage.output_tokens);
            row.cached_tokens = count(usage.cached_tokens);
            row.cost = usage.cost;
            row.upstream_request_id = usage.upstream_request_id.clone();
        }
        Some(row)
    }

    pub fn finish(
        mut self,
        status: u16,
        outcome: Outcome,
        usage: Option<&RelayUsage>,
        detail: Option<String>,
    ) {
        self.status(status);
        if let Some(row) = self.close(outcome, usage, detail) {
            write(&self.db, row);
        }
    }
}

fn write(db: &Arc<LocalDb>, row: ModelRequestRow) {
    let id = row.id.clone();
    let db = db.clone();
    if let Err(error) = run_db_blocking(move || async move {
        store::insert_model_request(&db, row)
            .await
            .map_err(|error| error.to_string())
    }) {
        log::warn!("served API: usage row {id} was not recorded: {error}");
    }
}

impl Drop for RequestLedger {
    fn drop(&mut self) {
        if let Some(row) = self.close(Outcome::ClientClosed, None, None) {
            let db = self.db.clone();
            std::thread::spawn(move || write(&db, row));
        }
    }
}

#[cfg(test)]
#[path = "requests_tests.rs"]
mod tests;
