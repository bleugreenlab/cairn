use cairn_common::run_contract::{clamp_run_item_timeout_ms, RUN_BATCH_CEILING_MS};

pub const MAX_HOST_ITEM_TIMEOUT_MS: u32 = cairn_common::run_contract::RUN_GRACE_WINDOW_MS as u32;

const _: () = assert!(MAX_HOST_ITEM_TIMEOUT_MS < RUN_BATCH_CEILING_MS);

pub fn clamp_host_item_timeout_ms(requested: Option<u32>) -> Option<u32> {
    requested.map(|ms| ms.min(MAX_HOST_ITEM_TIMEOUT_MS))
}

const HOST_ITEM_CAP_WHY: &str = "Decide and embed items run on the host and cannot suspend past it, and a `cairn.run` call from @cairn/sdk inside a shell or script item is held to the same cap, so there is no longer route to retry through.";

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

pub const RUN_ITEM_CEILING_WHY: &str = "A response or MCP-tool item suspends with its batch and runs to its own bound, up to the 6-hour ceiling on a single `run` batch, which no item outlives.";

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
