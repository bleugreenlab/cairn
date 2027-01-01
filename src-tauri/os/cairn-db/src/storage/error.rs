use std::panic::Location;
use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;

pub type DbResult<T> = Result<T, DbError>;

#[derive(Debug, Error)]
pub enum DbError {
    #[error(transparent)]
    Turso(#[from] turso::Error),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Tantivy(#[from] tantivy::TantivyError),

    #[error("database row conversion failed: {0}")]
    Row(String),

    #[error("database migration failed: {0}")]
    Migration(String),

    #[error("cut {0} still needs packed ledger history")]
    CutResumePackPending(String),

    #[error("database search failed: {0}")]
    Search(String),

    #[error("database transaction failed after {attempts} attempts over {elapsed:?}: {source}")]
    RetryExhausted {
        attempts: usize,
        elapsed: Duration,
        source: Box<DbError>,
    },

    #[error("database schema change exceeded its wall-clock budget before commit")]
    SchemaChangeBudgetExceeded,

    #[error(
        "pooled read at {}:{} exceeded the {bound:?} read bound after {elapsed:.1?}: {statement}",
        .caller.file(),
        .caller.line()
    )]
    ReadBoundExceeded {
        caller: &'static Location<'static>,
        bound: Duration,
        elapsed: Duration,
        statement: Arc<str>,
    },

    #[error(
        "ad hoc read at {}:{} was interrupted by database maintenance (a log fold) after \
         {elapsed:.1?}{}: {statement}",
        .caller.file(),
        .caller.line(),
        maintenance_outcome(.attempts, .still_closed_after)
    )]
    ReadInterruptedForMaintenance {
        caller: &'static Location<'static>,
        elapsed: Duration,
        statement: Arc<str>,
        attempts: usize,
        still_closed_after: Option<Duration>,
    },

    #[error(
        "{path} records {} that this Cairn build does not have (its migrations end at {build_latest}), so a newer build has migrated it. An older build would serve tables and rows a newer one changed or retired, so this build refuses to open the store and changed nothing in it. Upgrade Cairn to a build that includes every migration the store records, or point this build at a store of its own.",
        summarize_migrations(.unknown)
    )]
    StoreNewerThanBuild {
        path: String,
        unknown: Vec<String>,
        build_latest: String,
    },

    #[error("{0}")]
    ScanRefused(String),

    #[error("{0}")]
    Internal(String),
}

const NAMED_MIGRATIONS: usize = 5;

fn maintenance_outcome(attempts: &usize, still_closed_after: &Option<Duration>) -> String {
    match (attempts, still_closed_after) {
        (_, Some(waited)) => format!(
            ", and the database was still closed for maintenance {waited:.1?} later, so it was \
             not run again"
        ),
        (1, None) => String::new(),
        (attempts, None) => format!(", on each of its {attempts} attempts"),
    }
}

fn summarize_migrations(unknown: &[String]) -> String {
    let named = unknown
        .iter()
        .take(NAMED_MIGRATIONS)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    match unknown.len() {
        1 => format!("migration {named}"),
        count if count <= NAMED_MIGRATIONS => format!("migrations {named}"),
        count => format!("migrations {named} and {} more", count - NAMED_MIGRATIONS),
    }
}

const ABORTED_TRANSACTION: &str = "cannot commit - no transaction is active";

impl DbError {
    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }

    pub fn is_constraint(&self) -> bool {
        matches!(self, Self::Turso(turso::Error::Constraint(_)))
    }

    pub(crate) fn is_interrupt(&self) -> bool {
        matches!(self, Self::Turso(turso::Error::Interrupt(_)))
    }

    pub fn is_transient(&self) -> bool {
        self.is_retryable()
            || self.is_interrupt()
            || matches!(
                self,
                Self::RetryExhausted { .. }
                    | Self::ReadBoundExceeded { .. }
                    | Self::ReadInterruptedForMaintenance { .. }
            )
    }

    pub(crate) fn is_retryable(&self) -> bool {
        match self {
            Self::Turso(turso::Error::Busy(_)) | Self::Turso(turso::Error::BusySnapshot(_)) => true,
            Self::Turso(turso::Error::Error(message))
                if message.contains("Write-write conflict")
                    || message.contains("Database schema conflict")
                    || message.contains(ABORTED_TRANSACTION) =>
            {
                true
            }
            Self::RetryExhausted { source, .. } => source.is_retryable(),
            _ => false,
        }
    }
}
