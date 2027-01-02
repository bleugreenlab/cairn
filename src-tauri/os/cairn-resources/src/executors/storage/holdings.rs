use cairn_common::executor_protocol::{
    ExternalCacheBreakdown, RetiredHomeAccounting, RetiredHomeState,
};
use cairn_common::wire_vocabulary::Measurement;

use crate::executors::text::{age, bytes, reading, span};

fn external_cache_breakdown(caches: &ExternalCacheBreakdown) -> String {
    let parts = [
        ("catalog staging", caches.catalog_staging_bytes),
        ("catalog generations", caches.catalog_generations_bytes),
        ("dev targets", caches.dev_targets_bytes),
        ("CI targets", caches.ci_targets_bytes),
        ("asset cache", caches.asset_cache_bytes),
        ("sccache", caches.sccache_bytes),
    ]
    .into_iter()
    .filter(|(_, size)| *size > 0)
    .map(|(name, size)| format!("{name} {}", bytes(size)))
    .collect::<Vec<_>>();
    if parts.is_empty() {
        String::new()
    } else {
        format!(" ({})", parts.join(", "))
    }
}

const NODE_STORAGE_LISTED: usize = 12;

const NODE_CLEANUP_TARGET_MS: u64 = 24 * 60 * 60 * 1000;

pub(in crate::executors) fn render_node_storage(
    out: &mut String,
    on: &str,
    nodes: Option<&[cairn_common::executor_protocol::NodeStorageUsage]>,
    captured: u64,
) {
    let Some(nodes) = nodes.filter(|nodes| !nodes.is_empty()) else {
        return;
    };
    let sum = |pick: fn(&cairn_common::executor_protocol::NodeStorageUsage) -> Option<u64>| {
        nodes
            .iter()
            .filter_map(pick)
            .fold(0_u64, u64::saturating_add)
    };
    let unmeasured = nodes
        .iter()
        .filter(|node| node.scratch_bytes.is_none() || node.cache_bytes.is_none())
        .count();
    out.push_str(&format!(
        "- Node storage{on} (logical bytes): {} node{} · scratch {} · node caches {}{}\n",
        nodes.len(),
        if nodes.len() == 1 { "" } else { "s" },
        bytes(sum(|node| node.scratch_bytes)),
        bytes(sum(|node| node.cache_bytes)),
        if unmeasured > 0 {
            format!(" · {unmeasured} not yet measured")
        } else {
            String::new()
        },
    ));
    let mut listed: Vec<_> = nodes.iter().collect();
    listed.sort_by_key(|node| {
        std::cmp::Reverse(
            node.scratch_bytes
                .unwrap_or(0)
                .saturating_add(node.cache_bytes.unwrap_or(0)),
        )
    });
    for node in listed.iter().take(NODE_STORAGE_LISTED) {
        out.push_str(&format!("  - {}\n", node_storage_line(node, captured)));
    }
    if nodes.len() > NODE_STORAGE_LISTED {
        out.push_str(&format!(
            "  - and {} more\n",
            nodes.len() - NODE_STORAGE_LISTED
        ));
    }
}

fn node_storage_line(
    node: &cairn_common::executor_protocol::NodeStorageUsage,
    captured: u64,
) -> String {
    let measured = |value: Option<u64>| value.map_or_else(|| "not yet measured".into(), bytes);
    let owner = if node.owner_uri.is_empty() {
        format!("scratch {} (owner not recorded)", node.scratch_id)
    } else {
        node.owner_uri.clone()
    };
    let mut parts = vec![
        format!("scratch {}", measured(node.scratch_bytes)),
        format!("cache {}", measured(node.cache_bytes)),
    ];
    if node.dirty {
        parts.push("scratch holds writes not yet sent to the runner".into());
    }
    if node.holds > 0 {
        parts.push(format!(
            "held by {} live process{}",
            node.holds,
            if node.holds == 1 { "" } else { "es" }
        ));
    }
    if let Some(closed) = node.close_requested_at_unix_ms {
        let waited = captured.saturating_sub(closed);
        parts.push(format!(
            "node closed {}; deletion pending{}",
            age(waited),
            if waited > NODE_CLEANUP_TARGET_MS {
                ", past its 24 h cleanup target and still retried"
            } else {
                ""
            }
        ));
    }
    format!("{owner}: {}", parts.join(" · "))
}

pub(super) fn render_holdings(
    out: &mut String,
    on: &str,
    accounting_reading: &Measurement<cairn_common::executor_protocol::DiskAccounting>,
    volume_reading: &Measurement<cairn_common::executor_protocol::MachineVolume>,
    restored: Option<&cairn_common::executor_protocol::RestoredHoldings>,
    former_roots_reported: bool,
    captured: u64,
) {
    let aggregate_former_root = |former_build_root_bytes| {
        if former_roots_reported {
            String::new()
        } else {
            former_build_root_line(former_build_root_bytes)
        }
    };
    let on = if on.is_empty() {
        String::new()
    } else {
        format!(" {on}")
    };
    match accounting_reading.value() {
        Some(accounting) => {
            let categories = &accounting.categories;
            let other_top = if accounting.other_top.is_empty() {
                String::new()
            } else {
                format!(
                    " ({})",
                    accounting
                        .other_top
                        .iter()
                        .map(|entry| format!("{} {}", entry.path, bytes(entry.bytes)))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let retired_homes = if categories.retired_homes_bytes > 0 {
                format!(
                    " · retired executor homes {}",
                    bytes(categories.retired_homes_bytes)
                )
            } else {
                String::new()
            };
            let external_caches = external_cache_breakdown(&categories.external_caches);
            let discards = if categories.discards_bytes > 0 {
                format!(
                    " · discards pending deletion {}",
                    bytes(categories.discards_bytes)
                )
            } else {
                String::new()
            };
            out.push_str(&format!(
                "- Cairn holds{on} {} (logical bytes, accounting {}): live cells {} · external caches {}{external_caches} · quarantines {}{discards} · managed objects {} · warm caches {} · other {}{other_top}{retired_homes}\n",
                bytes(accounting.used_bytes),
                age(captured.saturating_sub(accounting_reading.measured_at_unix_ms)),
                bytes(categories.live_cells_bytes),
                bytes(categories.external_managed_caches_bytes),
                bytes(categories.quarantines_bytes),
                bytes(categories.managed_objects_bytes),
                bytes(categories.warm_caches_bytes),
                bytes(categories.temporary_other_bytes),
            ));
            out.push_str(&aggregate_former_root(categories.former_build_root_bytes));
            render_node_storage(out, &on, accounting.nodes.as_deref(), captured);
            render_unreclaimable(
                out,
                &accounting.unreclaimable,
                accounting.unreclaimable_truncated,
                captured,
            );
            for home in &accounting.retired_homes {
                out.push_str(&retired_home_line(home));
            }
            if accounting.is_partial() {
                out.push_str("- Accounting skipped:\n");
                for entry in &accounting.skipped {
                    out.push_str(&format!(
                        "  - `{}` ({:?}, {:?})\n",
                        entry.path, entry.operation, entry.reason
                    ));
                }
                let unlisted = accounting
                    .skipped_count()
                    .saturating_sub(accounting.skipped.len());
                if unlisted > 0 {
                    out.push_str(&format!("  - and {unlisted} more not listed\n"));
                }
            }
            if let Some(volume) = volume_reading.value() {
                // WHY: Unaccounted, never "not Cairn's": the walk covers what Cairn manages, and
                // Cairn's processes write outside it too.
                if accounting.is_partial() {
                    out.push_str(&format!(
                        "- Outside Cairn's accounting: not inferred — accounting is partial ({} entries skipped)\n",
                        accounting.skipped_count()
                    ));
                } else {
                    let used = volume.total_bytes.saturating_sub(volume.free_bytes);
                    out.push_str(&format!(
                        "- Outside Cairn's accounting (inferred: volume used minus Cairn's accounting): ~{} of the volume's {} used. Not necessarily another owner's: the walk does not count an earlier executor installation's home, deleted files a running process still holds open, toolchain and package caches Cairn does not manage, system temporary directories, or filesystem snapshots\n",
                        bytes(used.saturating_sub(accounting.used_bytes)),
                        bytes(used)
                    ));
                }
            }
        }
        None => {
            out.push_str(&format!(
                "- Cairn holds{on}: {}\n",
                reading(accounting_reading, captured, |_| String::new())
            ));
            if let Some(restored) = restored {
                let other_top = restored
                    .other_top
                    .iter()
                    .map(|entry| format!("{} {}", entry.path, bytes(entry.bytes)))
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push_str(&format!(
                    "- As of the last walk (restored), {}: {}largest other {}\n",
                    age(captured.saturating_sub(restored.measured_at_unix_ms)),
                    if restored.quarantines_bytes == 0 {
                        String::new()
                    } else {
                        format!("quarantines {}; ", bytes(restored.quarantines_bytes))
                    },
                    if other_top.is_empty() {
                        "none".to_string()
                    } else {
                        other_top
                    },
                ));
                out.push_str(&aggregate_former_root(restored.former_build_root_bytes));
                render_unreclaimable(out, &restored.unreclaimable, 0, captured);
            }
        }
    }
}

fn former_build_root_line(former_build_root_bytes: u64) -> String {
    if former_build_root_bytes == 0 {
        return String::new();
    }
    format!(
        "- Former build root: {} under the home (its build-slots, managed-objects, dependency-catalog and tool-cache, left when the build root moved), reclaimed by retirement (cairn/6762), not by the storage ladder\n",
        bytes(former_build_root_bytes)
    )
}

pub(super) fn render_former_build_roots(
    out: &mut String,
    roots: &[cairn_common::executor_protocol::FormerBuildRootReport],
    captured: u64,
) {
    use cairn_common::executor_protocol::FormerBuildRootState;
    for root in roots {
        let name = if root.home {
            format!("{} (the home; its machine authority stays)", root.root)
        } else {
            root.root.clone()
        };
        let amount = match root.measured_at_unix_ms {
            None => "not yet measured".to_string(),
            Some(at) => {
                let held = &root.bytes;
                let parts = [
                    ("cells", held.cells_bytes),
                    ("forensic holds", held.quarantines_bytes),
                    ("catalog", held.catalog_bytes),
                    ("tool cache", held.tool_cache_bytes),
                    ("managed objects", held.managed_objects_bytes),
                    ("warm caches", held.warm_caches_bytes),
                    ("external caches", held.external_caches_bytes),
                ]
                .into_iter()
                .filter(|(_, size)| *size > 0)
                .map(|(what, size)| format!("{what} {}", bytes(size)))
                .collect::<Vec<_>>();
                format!(
                    "{}{} awaiting retirement{} (measured {}{})",
                    if root.measurement_complete {
                        ""
                    } else {
                        "at least "
                    },
                    bytes(held.total()),
                    if parts.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", parts.join(", "))
                    },
                    age(captured.saturating_sub(at)),
                    if root.last_pass_at_unix_ms.is_some_and(|pass| pass > at) {
                        ", last known"
                    } else {
                        ""
                    },
                )
            }
        };
        let state = match root.state {
            FormerBuildRootState::Pending => {
                "retirement begins with the next storage sweep".to_string()
            }
            FormerBuildRootState::Retiring => "retiring".to_string(),
            FormerBuildRootState::Held => match root.held_until_unix_ms {
                Some(until) if until > captured => format!(
                    "held as forensic evidence for {} more",
                    span(until - captured)
                ),
                _ => "held; its window has ended and the next sweep removes it".to_string(),
            },
            FormerBuildRootState::Occupied => {
                "occupied; deferred, and retried each sweep".to_string()
            }
            FormerBuildRootState::Unavailable => {
                "unavailable; nothing under it is touched until it is reachable as itself"
                    .to_string()
            }
            FormerBuildRootState::Retrying => "retrying".to_string(),
            FormerBuildRootState::Unknown => "in a state this runner does not know".to_string(),
        };
        let detail = root
            .detail
            .as_deref()
            .map_or_else(String::new, |detail| format!(" ({detail})"));
        let reclaimed = if root.reclaimed_bytes > 0 {
            format!(" · {} reclaimed so far", bytes(root.reclaimed_bytes))
        } else {
            String::new()
        };
        out.push_str(&format!(
            "- Former build root {name}: {amount}; {state}{detail}{reclaimed}. Reclaimed by retirement (cairn/6762), not by the storage ladder\n"
        ));
    }
    if roots.iter().any(|root| !root.home) {
        out.push_str("  - A separate former root on a volume other than the home's or the build root's, or any separate former root on Windows, is counted on its line above only: its bytes are in no volume's Cairn total, so those totals are not the whole of what retirement still holds\n");
    }
}

fn render_unreclaimable(
    out: &mut String,
    holdings: &[cairn_common::executor_protocol::UnreclaimableHolding],
    truncated: usize,
    captured: u64,
) {
    if holdings.is_empty() {
        return;
    }
    let total = holdings
        .iter()
        .fold(0_u64, |sum, holding| sum.saturating_add(holding.bytes));
    out.push_str(&format!(
        "- Unreclaimable holdings: {} ({}; no retention rule reaches these bytes)\n",
        holdings.len() + truncated,
        bytes(total),
    ));
    for holding in holdings {
        let written = holding.newest_modified_unix_ms.map_or_else(
            || "last written unknown".to_string(),
            |at| format!("last written {}", age(captured.saturating_sub(at))),
        );
        let owner = holding
            .owner
            .as_deref()
            .map_or_else(String::new, |owner| format!(", owner {owner}"));
        let issue = holding
            .issue
            .as_deref()
            .map_or_else(String::new, |issue| format!(", rule owed by {issue}"));
        out.push_str(&format!(
            "  - `{}`: {}, {written}, {}{owner}{issue}\n",
            holding.path,
            bytes(holding.bytes),
            holding.reason.label(),
        ));
    }
    if truncated > 0 {
        out.push_str(&format!("  - and {truncated} more not listed\n"));
    }
}

fn retired_home_line(home: &RetiredHomeAccounting) -> String {
    let at = |unix_ms: u64| {
        cairn_core::internal::clock::stamp_millis_with_seconds(unix_ms as i64)
            .unwrap_or_else(|| "an unknown time".to_string())
    };
    let what = match &home.state {
        RetiredHomeState::Reclaiming => format!("{}, reclaiming", bytes(home.bytes)),
        RetiredHomeState::Held {
            pids,
            unknown,
            detail,
        } => {
            let who = if *unknown {
                "left in place: whether a process uses it could not be determined".to_string()
            } else {
                match pids.as_slice() {
                    [] => "left in place: held by a live process".to_string(),
                    [pid] => format!("held by 1 process (pid {pid})"),
                    pids => format!(
                        "held by {} processes (pids {})",
                        pids.len(),
                        pids.iter()
                            .map(u32::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                }
            };
            let detail = detail
                .as_deref()
                .map(|detail| format!(" — {detail}"))
                .unwrap_or_default();
            format!(
                "{}, {who}; reclaimed once it is released{detail}",
                bytes(home.bytes)
            )
        }
        RetiredHomeState::RetainedRunnerState {
            bytes_freed,
            at_unix_ms,
        } => format!(
            "reclaimed {} at {}; {} retained: runner state (cairn.db), the operator's to remove",
            bytes(*bytes_freed),
            at(*at_unix_ms),
            bytes(home.bytes)
        ),
        RetiredHomeState::Refused { reason } => {
            format!("{}, left alone: {reason}", bytes(home.bytes))
        }
        RetiredHomeState::Reclaimed {
            bytes_freed,
            at_unix_ms,
        } => format!("reclaimed {} at {}", bytes(*bytes_freed), at(*at_unix_ms)),
    };
    format!(
        "- Retired executor home {} (retired {}): {what}\n",
        home.path,
        at(home.retired_at_unix_ms)
    )
}
