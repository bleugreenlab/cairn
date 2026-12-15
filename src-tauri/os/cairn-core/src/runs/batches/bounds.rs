//! Time bounds shared by routed batches and host invocations.

/// The largest kill bound a `run` item may carry. "Too long" has exactly one
/// authority — the batch ceiling — and this is that ceiling expressed as an
/// item budget, so an item can never be killed by a quieter bound underneath the
/// one the batch already enforces.
pub const MAX_RUN_ITEM_TIMEOUT_MS: u32 = cairn_common::run_contract::RUN_BATCH_CEILING_MS;

/// The single clamp that turns a requested `timeout` into a real kill bound.
///
/// `None` means "run to completion": the item is bounded only by the batch
/// ceiling, which is the same loud guard a never-exiting command already hits.
/// An explicit value is honored up to that ceiling and never converted into
/// anything else.
///
/// Every layer that needs an item's budget routes through here — the executor
/// batch, the host-local item, the REPL send — so the maximum the schema
/// advertises is provably the maximum enforced. Three layers once answered this
/// question independently with two different answers, and the smallest of them
/// discarded a full test suite's output at eleven minutes.
pub fn clamp_run_item_timeout_ms(requested: Option<u32>) -> u32 {
    requested
        .unwrap_or(MAX_RUN_ITEM_TIMEOUT_MS)
        .min(MAX_RUN_ITEM_TIMEOUT_MS)
}

/// The largest kill bound a host item that cannot suspend may carry: a decide,
/// a REPL send, or an executor action.
///
/// A batch of only these items never suspends (by design),
/// so the call stays attached to its socket. The host answers within the grace
/// window, so such an item that outlived grace could not deliver its result at
/// all: the transport gives up first and the whole batch is discarded with no
/// output. Capping the bound at grace converts that silent transport death into
/// an ordinary item timeout with a real result block.
///
/// Response and MCP-tool items are host items too, but their batch suspends
/// or goes to the background,
/// so they take the run-item ceiling instead ([`response_item_bound`]).
pub const MAX_HOST_ITEM_TIMEOUT_MS: u32 = cairn_common::run_contract::RUN_GRACE_WINDOW_MS as u32;

/// The ordering between the two item bounds is the whole point, so it is checked
/// at compile time rather than by a test that could be deleted.
const _: () = assert!(MAX_HOST_ITEM_TIMEOUT_MS < MAX_RUN_ITEM_TIMEOUT_MS);

/// The clamp for the kill bound of a host item that cannot suspend. `None` is
/// preserved rather than filled, so a caller with a meaningful default of its
/// own below this bound keeps it; "run to completion" is a promise only a batch
/// that can suspend can keep.
pub fn clamp_host_item_timeout_ms(requested: Option<u32>) -> Option<u32> {
    requested.map(|ms| ms.min(MAX_HOST_ITEM_TIMEOUT_MS))
}

/// Why a decision made from `run` cannot outlive [`MAX_HOST_ITEM_TIMEOUT_MS`],
/// for the agent whose call just hit it. A `cairn.run` from @cairn/sdk inside a
/// shell or script item lands on this same host path, so it is named too;
/// otherwise it reads as the way around the cap.
///
/// Decide keeps the cap on purpose: it is single-pass, bounded by its own
/// per-request and probe timeouts, and a decision that needs minutes is the
/// wrong verb rather than a reason to suspend.
const HOST_ITEM_CAP_WHY: &str = "Decide and embed items run on the host and cannot suspend past it, and a `cairn.run` call from @cairn/sdk inside a shell or script item is held to the same cap, so there is no longer route to retry through.";

/// The bound a decide item runs under: its own ask when that fits under the
/// host-item cap, the cap otherwise. The ask is carried along so a timeout can
/// say which of the two decided it.
pub fn host_item_bound(requested: Option<u32>) -> crate::responses::InvocationBound {
    let limit = clamp_host_item_timeout_ms(requested).unwrap_or(MAX_HOST_ITEM_TIMEOUT_MS);
    let duration = |ms: u32| std::time::Duration::from_millis(u64::from(ms));
    crate::responses::InvocationBound {
        limit: duration(limit),
        cap: (requested != Some(limit)).then(|| crate::responses::BoundCap {
            name: "host-item cap",
            requested: requested.map(duration),
            why: HOST_ITEM_CAP_WHY,
        }),
    }
}

/// Why a response or MCP-tool item cannot outlive the run-item ceiling.
pub const RUN_ITEM_CEILING_WHY: &str = "A response or MCP-tool item suspends with its batch and runs to its own bound, up to the 6-hour ceiling on a single `run` batch, which no item outlives.";

/// The bound a response or MCP-tool item runs under: its own ask up to the
/// run-item ceiling, and the ceiling when it asked for nothing (a response
/// definition's own timeout still governs each provider request). Either can
/// reach the ceiling because its batch suspends
/// or goes to the background, so no call is killed for want
/// of a declared bound.
pub fn response_item_bound(requested: Option<u32>) -> crate::responses::InvocationBound {
    let limit = clamp_run_item_timeout_ms(requested);
    let duration = |ms: u32| std::time::Duration::from_millis(u64::from(ms));
    crate::responses::InvocationBound {
        limit: duration(limit),
        cap: (requested != Some(limit)).then(|| crate::responses::BoundCap {
            name: "run-item ceiling",
            requested: requested.map(duration),
            why: RUN_ITEM_CEILING_WHY,
        }),
    }
}
