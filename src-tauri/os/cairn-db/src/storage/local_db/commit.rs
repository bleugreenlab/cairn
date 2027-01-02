use std::future::Future;
use std::time::Instant;

use cairn_platform::stack::off_frame;

use crate::storage::commit_watch::{watch_commit, CommitWatchBounds, ReturnedOn};

use super::gate::{ConnectionGate, ConnectionSlot};
use super::holder::Holder;
use super::Captures;

pub(super) fn is_commit(sql: &str) -> bool {
    let sql = sql.trim().trim_end_matches(';').trim_end();
    sql.eq_ignore_ascii_case("COMMIT")
        || sql.eq_ignore_ascii_case("END")
        || sql.eq_ignore_ascii_case("COMMIT TRANSACTION")
        || sql.eq_ignore_ascii_case("END TRANSACTION")
}

pub(in crate::storage) fn strip_leading_sql_noise(mut sql: &str) -> &str {
    loop {
        sql = sql.trim_start();
        if let Some(rest) = sql.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(idx) => &rest[idx + 1..],
                None => "",
            };
        } else if let Some(rest) = sql.strip_prefix("/*") {
            sql = match rest.find("*/") {
                Some(idx) => &rest[idx + 2..],
                None => "",
            };
        } else {
            return sql;
        }
    }
}

fn contains_ascii_ignore_case(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    let haystack = haystack.as_bytes();
    if needle.is_empty() || haystack.len() < needle.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

pub(super) fn may_commit(sql: &str) -> bool {
    let trimmed = strip_leading_sql_noise(sql);
    let first_word_end = trimmed
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(trimmed.len());
    let first = &trimmed[..first_word_end];
    if first.is_empty() {
        return false;
    }
    if first.eq_ignore_ascii_case("BEGIN")
        || first.eq_ignore_ascii_case("ROLLBACK")
        || first.eq_ignore_ascii_case("SAVEPOINT")
        || first.eq_ignore_ascii_case("RELEASE")
        || first.eq_ignore_ascii_case("EXPLAIN")
    {
        return false;
    }
    if first.eq_ignore_ascii_case("SELECT") || first.eq_ignore_ascii_case("VALUES") {
        return contains_ascii_ignore_case(trimmed, "nextval")
            || contains_ascii_ignore_case(trimmed, "setval");
    }
    true
}

// WHY: never cancelled or given an erroring deadline: a dropped commit can still commit.
pub(super) fn watched_commit<'s, T: Send + 's>(
    commit: impl Future<Output = turso::Result<T>> + Send + 's,
    slot: &'s ConnectionSlot,
) -> impl Future<Output = turso::Result<T>> + Send + Captures<&'s ()> {
    watched_commit_parts(commit, &slot.holder, &slot.gate)
}

struct PendingCommit<'a>(&'a Holder);

impl<'a> PendingCommit<'a> {
    fn new(holder: &'a Holder) -> Self {
        *holder
            .0
            .commit_pending_since
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(Instant::now());
        Self(holder)
    }
}

impl Drop for PendingCommit<'_> {
    fn drop(&mut self) {
        *self
            .0
             .0
            .commit_pending_since
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;
    }
}

pub(super) fn watched_commit_parts<'s, T: Send + 's>(
    commit: impl Future<Output = turso::Result<T>> + Send + 's,
    holder: &'s Holder,
    gate: &'s ConnectionGate,
) -> impl Future<Output = turso::Result<T>> + Send + Captures<&'s ()> {
    // WHY: off-frame so callers hold only a pointer, even where unoptimized Box::pin inlines it.
    off_frame(move || async move {
        let _pending = PendingCommit::new(holder);
        let bounds = CommitWatchBounds::PRODUCTION;
        let (result, watch) = watch_commit(commit, bounds, |pending, repolls| {
            log::info!(
                "slow commit: {} pending {} ms, re-polled {repolls} times; {}",
                holder.statement(),
                pending.as_millis(),
                gate.neighbourhood(),
            );
        })
        .await;
        if watch.elapsed >= bounds.slow_after || watch.returned_on == ReturnedOn::Repoll {
            let outcome = match &result {
                Ok(_) => "committed".to_owned(),
                Err(error) => format!("failed: {error}"),
            };
            log::info!(
                "slow commit: {} returned after {} ms, re-polled {} times, returned on {}; {outcome}",
                holder.statement(),
                watch.elapsed.as_millis(),
                watch.repolls,
                watch.returned_on,
            );
        }
        result
    })
}
