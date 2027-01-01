// WHY: This registry is process-local. A batch placed before restart can still block acquisition on the executor's operation lock.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Occupant {
    pub request_id: String,
    pub handle: String,
    pub executor_id: Option<String>,
}

#[derive(Debug)]
pub enum HomeClaim {
    Tenant(Tenancy),
    Elsewhere(Occupant),
    Wait(Occupant),
}

static HOMES: LazyLock<Mutex<HashMap<String, Occupant>>> = LazyLock::new(Default::default);
static DEFERRED: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);
static VACATED: LazyLock<tokio::sync::Notify> = LazyLock::new(tokio::sync::Notify::new);

fn homes() -> std::sync::MutexGuard<'static, HashMap<String, Occupant>> {
    HOMES.lock().unwrap_or_else(|p| p.into_inner())
}

pub fn claim(job_id: &str, request_id: &str, handle: &str, commits: bool) -> HomeClaim {
    let mut homes = homes();
    match homes.get(job_id) {
        Some(occupant) if occupant.request_id != request_id => match commits {
            true => HomeClaim::Wait(occupant.clone()),
            false => HomeClaim::Elsewhere(occupant.clone()),
        },
        _ => {
            homes.insert(
                job_id.to_string(),
                Occupant {
                    request_id: request_id.to_string(),
                    handle: handle.to_string(),
                    executor_id: None,
                },
            );
            HomeClaim::Tenant(Tenancy {
                job_id: job_id.to_string(),
                request_id: request_id.to_string(),
                on_refresh: None,
            })
        }
    }
}

pub fn occupant(job_id: &str) -> Option<Occupant> {
    homes().get(job_id).cloned()
}

// WHY: Take the homes lock before the deferred lock. Recording under both locks binds a refresh to the observed tenancy, not its successor.
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn defer_terminal_refresh(job_id: &str) -> Option<Occupant> {
    let homes = homes();
    let occupant = homes.get(job_id)?.clone();
    DEFERRED
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(job_id.to_string(), occupant.request_id.clone());
    Some(occupant)
}

pub(crate) fn reserve_terminal_refresh(job_id: &str) -> Result<Tenancy, Occupant> {
    let mut homes = homes();
    if let Some(occupant) = homes.get(job_id) {
        DEFERRED
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(job_id.to_string(), occupant.request_id.clone());
        return Err(occupant.clone());
    }
    let request_id = format!("terminal-refresh:{}", uuid::Uuid::new_v4());
    homes.insert(
        job_id.to_string(),
        Occupant {
            request_id: request_id.clone(),
            handle: String::new(),
            executor_id: None,
        },
    );
    Ok(Tenancy {
        job_id: job_id.to_string(),
        request_id,
        on_refresh: None,
    })
}

// WHY: Register the wake before reading the home so a concurrent tenancy drop cannot be missed.
pub async fn vacancy(job_id: &str, request_id: &str, bound: Duration) {
    let notified = VACATED.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if occupant(job_id).is_none_or(|occupant| occupant.request_id == request_id) {
        return;
    }
    let _ = tokio::time::timeout(bound, notified).await;
}

pub fn terminal_refusal(slug: &str, occupant: &Occupant) -> String {
    if occupant.request_id.starts_with("terminal-refresh:") {
        return format!("Could not start terminal `{slug}`: this job's working tree is reconciling its terminal checkout. Nothing was started. Create the terminal once reconciliation finishes.");
    }
    format!(
        "Could not start terminal `{slug}`: this job's working tree is running batch `{handle}`, and the tree runs one thing at a time. Nothing was started. Create the terminal once that batch settles.",
        handle = occupant.handle
    )
}

pub struct Tenancy {
    job_id: String,
    request_id: String,
    on_refresh: Option<Box<dyn FnOnce() + Send>>,
}

impl std::fmt::Debug for Tenancy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tenancy")
            .field("job_id", &self.job_id)
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}

impl Tenancy {
    pub fn refresh_on_release(mut self, callback: impl FnOnce() + Send + 'static) -> Self {
        self.on_refresh = Some(Box::new(callback));
        self
    }

    pub fn located(&self, executor_id: &str) {
        if let Some(occupant) = homes()
            .get_mut(&self.job_id)
            .filter(|occupant| occupant.request_id == self.request_id)
        {
            occupant.executor_id = Some(executor_id.to_string());
        }
    }
}

impl Drop for Tenancy {
    fn drop(&mut self) {
        let refresh = {
            let mut homes = homes();
            if homes
                .get(&self.job_id)
                .is_some_and(|occupant| occupant.request_id == self.request_id)
            {
                homes.remove(&self.job_id);
                DEFERRED
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&self.job_id)
                    .as_deref()
                    == Some(self.request_id.as_str())
            } else {
                false
            }
        };
        VACATED.notify_waiters();
        if refresh {
            if let Some(callback) = self.on_refresh.take() {
                callback();
            }
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub fn set_occupant(job_id: &str, occupant: Occupant) {
        homes().insert(job_id.to_string(), occupant);
    }

    pub fn forget(job_id: &str) {
        homes().remove(job_id);
        DEFERRED
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(job_id);
    }
}
