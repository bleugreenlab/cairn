use super::super::corpus::*;
use super::rows::{Historical, Res};

pub(super) struct SplitRegions {
    pub(super) boundary: u64,
    pub(super) tuning: ReplayWindows,
    pub(super) heldout: ReplayWindows,
    pub(super) excluded_bursts: usize,
}

pub(super) fn split_regions(history: &[Historical]) -> Res<SplitRegions> {
    let windows = burst_windows(history);
    let kept: Vec<_> = windows
        .iter()
        .copied()
        .filter(|(start, end)| {
            let a: Vec<_> = history
                .iter()
                .filter(|h| h.known_arrival && h.queued >= *start && h.queued <= *end)
                .collect();
            a.len() >= 20
                || a.iter().any(|h| {
                    waiting_intervals(h)
                        .iter()
                        .any(|(start, end)| end - start >= 30_000)
                })
        })
        .collect();
    let bounded = split_bounds(history, &kept);
    let (_, boundary) = split_windows(&bounded)?;
    let boundary = boundary[0].0;
    let tw: Vec<_> = kept
        .iter()
        .copied()
        .filter(|(start, _)| *start < boundary)
        .collect();
    let hw: Vec<_> = kept
        .iter()
        .copied()
        .filter(|(start, _)| *start >= boundary)
        .collect();
    Ok(SplitRegions {
        boundary,
        tuning: tw,
        heldout: hw,
        excluded_bursts: windows.len() - kept.len(),
    })
}
pub(super) fn validate_capture_window(window_end: u64) -> Res<()> {
    if window_end >= SEAT_MODEL_CUTOFF_UNIX_MS {
        return Err("capture window reaches seat deployment".into());
    }
    Ok(())
}
pub(super) fn seeded_machine(h: &Historical, region_start: u64) -> Option<&str> {
    let measured = h.arrival.observed_duration_ms.is_some();
    let running = h.claim.is_some_and(|claim| claim < region_start) && h.end > region_start;
    if measured && running {
        h.arrival.historical_machine.as_deref()
    } else {
        None
    }
}
pub(super) fn split_bounds(history: &[Historical], kept: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut reach = 0;
    kept.iter()
        .map(|&(start, wait_end)| {
            let members = history
                .iter()
                .filter(|h| h.known_arrival && h.queued <= wait_end)
                .map(|h| h.end);
            let seeds = history
                .iter()
                .filter(|h| seeded_machine(h, start).is_some())
                .map(|h| h.end);
            reach = members.chain(seeds).fold(reach.max(wait_end), u64::max);
            (start, reach)
        })
        .collect()
}
pub(super) fn rebase(mut a: Arrival, start: u64) -> Arrival {
    a.at_ms = a.at_ms.saturating_sub(start);
    a.waiting_since_ms = a.waiting_since_ms.saturating_sub(start);
    a.horizon_ms = a.horizon_ms.saturating_sub(start);
    a.reserve_from_ms = a.reserve_from_ms.saturating_sub(start);
    a.withdrawal_ms = a.withdrawal_ms.map(|v| v.saturating_sub(start));
    a
}
pub(super) fn waiting_intervals(h: &Historical) -> Vec<(u64, u64)> {
    let mut intervals = Vec::new();
    let mut waiting = None;
    for row in &h.rows {
        if !row.binding_transition(&row.state) {
            continue;
        }
        match row.state.as_str() {
            "queued" => {
                if waiting.is_none() {
                    waiting = Some(if h.arrival.seat.is_some() && row.sequence == 0 {
                        h.queued
                    } else {
                        row.at
                    });
                }
            }
            "claimed" | "completed" | "cancelled" | "expired" => {
                if let Some(start) = waiting.take() {
                    intervals.push((start, row.at.max(start)));
                }
            }
            _ => {}
        }
    }
    if let Some(start) = waiting {
        intervals.push((start, h.end.max(start)));
    }
    intervals
}
fn merge_regions(mut intervals: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    intervals.sort_unstable();
    let mut regions: Vec<(u64, u64)> = Vec::new();
    for (start, end) in intervals {
        if let Some(last) = regions.last_mut() {
            if start.saturating_sub(last.1) < 300_000 {
                last.1 = last.1.max(end);
                continue;
            }
        }
        regions.push((start, end));
    }
    regions
}
pub(super) fn burst_windows(history: &[Historical]) -> Vec<(u64, u64)> {
    let mut hulls = Vec::new();
    for h in history.iter().filter(|h| h.known_arrival) {
        let intervals = waiting_intervals(h);
        if let (Some(first), Some(last)) = (intervals.first(), intervals.last()) {
            hulls.push((first.0, last.1));
        }
    }
    loop {
        let regions = merge_regions(hulls.clone());
        let mut changed = false;
        for (start, _) in &regions {
            for h in history.iter().filter(|h| {
                h.known_arrival
                    && h.arrival.observed_duration_ms.is_none()
                    && h.queued < *start
                    && h.claim.is_some_and(|claim| claim < *start)
                    && h.end > *start
            }) {
                let bridge = (h.queued, *start);
                if !hulls.contains(&bridge) {
                    hulls.push(bridge);
                    changed = true;
                }
            }
        }
        if !changed {
            return regions;
        }
    }
}
pub(super) type ReplayWindow = (u64, u64);
pub(super) type ReplayWindows = Vec<ReplayWindow>;
pub(super) fn split_windows(w: &[ReplayWindow]) -> Res<(ReplayWindows, ReplayWindows)> {
    if w.len() < 2 {
        return Err("need two whole qualifying bursts".into());
    }
    let target = (w.len() as f64 * 0.7).round() as usize;
    let cut = (1..w.len())
        .filter(|i| w[*i].0.saturating_sub(w[*i - 1].1) >= PURGE_GAP_MS)
        .min_by_key(|i| i.abs_diff(target))
        .ok_or("no one-hour purge gap between bursts")?;
    Ok((w[..cut].to_vec(), w[cut..].to_vec()))
}
