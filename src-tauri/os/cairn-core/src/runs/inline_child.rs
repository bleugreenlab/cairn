//! A call a JavaScript cell makes inline: the host-only mode that keeps a
//! nested `run`, `waitFor` or approval beneath it from suspending its caller.
//!
//! A cell's child call has no provider tool use of its own, so nothing could
//! resume a turn with its result: a durable park would hang the parent turn on
//! a tool use that does not exist. The dispatcher that runs the cell selects
//! this mode outside the child's payload, by handing the child's handler an
//! [`InlineChild`]. Nothing in a request or payload can construct one.
//!
//! Two reaches carry the mode. Inside the child's own task the write handler
//! serves the child under [`crate::callback::delivery::Delivery::inline_child`].
//! A `run` batch is adjudicated on other tasks too (its own spawned task, an
//! executor-relayed sandbox crossing), where no task-local reaches, so the
//! batch keeps an [`InlineChildMark`] for its whole life: it names the child's
//! host-minted callback id, and the fence re-enters the inline delivery for a
//! crossing raised under it ([`serve_marked`]). A mark only ever withholds
//! suspension; it grants nothing, so a top-level request that happened to
//! reuse a marked id would be held to stricter rules, never looser ones.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

/// Why a wait beneath an inline child ended without an answer instead of
/// suspending.
pub const NO_SUSPENSION_INLINE: &str = "this was asked inside a JavaScript cell's call, which cannot suspend for an answer; make the call at top level to wait for it";

/// The deadline by which the cell must have its answer, keyed by the child's
/// callback id, for every child whose mark is alive.
static MARKED: LazyLock<Mutex<HashMap<String, (tokio::time::Instant, usize)>>> =
    LazyLock::new(Default::default);

fn marked() -> std::sync::MutexGuard<'static, HashMap<String, (tokio::time::Instant, usize)>> {
    MARKED.lock().unwrap_or_else(|p| p.into_inner())
}

/// One child call of a JavaScript cell, answered to that cell by `deadline`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineChild {
    deadline: tokio::time::Instant,
}

impl InlineChild {
    /// Only the host builds one, from the cell's own monotonic deadline.
    pub fn new(deadline: tokio::time::Instant) -> Self {
        Self { deadline }
    }

    pub fn deadline(&self) -> tokio::time::Instant {
        self.deadline
    }

    /// What is left of the cell's time.
    pub fn remaining(&self) -> std::time::Duration {
        self.deadline
            .saturating_duration_since(tokio::time::Instant::now())
    }

    /// The delivery that serves this child in its own task.
    pub fn delivery(&self) -> std::sync::Arc<crate::callback::delivery::Delivery> {
        crate::callback::delivery::Delivery::inline_child(self.deadline.into_std())
    }

    /// Mark `request`, a child whose callback id the host minted, as this
    /// inline child for as long as the returned mark lives.
    pub fn mark(
        &self,
        request: &cairn_common::protocol::CallbackRequest,
    ) -> Result<InlineChildMark, String> {
        let Some(callback_id) = request.callback_id.clone() else {
            return Err("an inline child call needs the callback id its host minted".into());
        };
        let mut marked = marked();
        let entry = marked
            .entry(callback_id.clone())
            .or_insert((self.deadline, 0));
        entry.0 = entry.0.min(self.deadline);
        entry.1 += 1;
        Ok(InlineChildMark { callback_id })
    }
}

/// Keeps a child's callback id marked as an inline child until dropped.
#[derive(Debug)]
pub struct InlineChildMark {
    callback_id: String,
}

impl Drop for InlineChildMark {
    fn drop(&mut self) {
        let mut marked = marked();
        if let Some(entry) = marked.get_mut(&self.callback_id) {
            entry.1 -= 1;
            if entry.1 == 0 {
                marked.remove(&self.callback_id);
            }
        }
    }
}

/// The inline child `request` is, if a live mark names its callback id.
pub fn marked_child(request: &cairn_common::protocol::CallbackRequest) -> Option<InlineChild> {
    let callback_id = request.callback_id.as_deref()?;
    marked()
        .get(callback_id)
        .map(|(deadline, _)| InlineChild::new(*deadline))
}

/// Run `wait` (a wait on the operator raised for `request`) as an inline
/// child's when a live mark names `request` and no inline delivery is already
/// being served, so it withdraws at the cell's deadline instead of parking.
pub async fn serve_marked<F: std::future::Future>(
    request: &cairn_common::protocol::CallbackRequest,
    wait: F,
) -> F::Output {
    match marked_child(request) {
        Some(child) if !crate::callback::delivery::serving_inline_child() => {
            crate::callback::delivery::serve_delivery(child.delivery(), wait).await
        }
        _ => wait.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child_request(callback_id: Option<&str>) -> cairn_common::protocol::CallbackRequest {
        cairn_common::protocol::CallbackRequest {
            tool: "run".into(),
            callback_id: callback_id.map(str::to_owned),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_mark_lives_as_long_as_its_last_holder_and_names_the_earliest_deadline() {
        let now = tokio::time::Instant::now();
        let request = child_request(Some(&cairn_common::protocol::mint_callback_id()));
        assert_eq!(marked_child(&request), None);
        let late = InlineChild::new(now + std::time::Duration::from_secs(9));
        let early = InlineChild::new(now + std::time::Duration::from_secs(3));
        let first = late.mark(&request).unwrap();
        let second = early.mark(&request).unwrap();
        assert_eq!(marked_child(&request), Some(early));
        drop(first);
        assert_eq!(marked_child(&request), Some(early));
        drop(second);
        assert_eq!(marked_child(&request), None);
        assert!(late.mark(&child_request(None)).is_err());
    }

    #[tokio::test]
    async fn a_marked_request_is_served_as_an_inline_child_and_an_unmarked_one_is_not() {
        let request = child_request(Some(&cairn_common::protocol::mint_callback_id()));
        let child =
            InlineChild::new(tokio::time::Instant::now() + std::time::Duration::from_secs(5));
        assert!(
            !serve_marked(&request, async {
                crate::callback::delivery::serving_inline_child()
            })
            .await
        );
        let _mark = child.mark(&request).unwrap();
        assert!(
            serve_marked(&request, async {
                crate::callback::delivery::serving_inline_child()
            })
            .await
        );
    }
}
