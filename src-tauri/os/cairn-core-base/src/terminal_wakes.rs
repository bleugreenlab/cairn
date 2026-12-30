use crate::execution_outputs::RetainedNotice;
use cairn_attention::runtime::AttentionRuntime;
use cairn_attention::wakes::types::*;
use cairn_attention::wakes::{route_wake, route_wake_sync};
use cairn_domain::DeliveryUrgency;

fn fmt_runtime(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    }
}

#[doc(hidden)]
pub fn format_terminal_exit_message(
    slug: &str,
    terminal_uri: &str,
    exit_code: Option<i32>,
    runtime_secs: Option<i64>,
    tail: Option<&str>,
    reason: Option<&str>,
    retained: Option<&RetainedNotice>,
) -> String {
    let mut out = match reason.map(str::trim).filter(|reason| !reason.is_empty()) {
        Some(reason) => format!("[Terminal exit] `{slug}` ended — {reason}."),
        None => {
            let code = match exit_code {
                Some(code) => format!("exit code {code}"),
                None => "exit code unknown".to_string(),
            };
            format!("[Terminal exit] `{slug}` finished — {code}.")
        }
    };
    if let Some(rt) = runtime_secs {
        out.push_str(&format!(" Ran {}.", fmt_runtime(rt)));
    }
    match retained {
        Some(notice) => {
            out.push_str(&format!(
                " Read {} for its retained output, {}.",
                notice.uri, notice.retention
            ));
            if let Some(disclosure) = notice.disclosure.as_deref() {
                out.push_str(&format!(" Note: {disclosure}."));
            }
        }
        None => out.push_str(&format!(" Read {terminal_uri} for its output.")),
    }
    if let Some(tail) = tail.map(str::trim).filter(|t| !t.is_empty()) {
        out.push_str(&format!("\n\nFinal output:\n```\n{tail}\n```"));
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn terminal_exit_event(
    slug: &str,
    terminal_uri: &str,
    exit_code: Option<i32>,
    runtime_secs: Option<i64>,
    tail: Option<&str>,
    reason: Option<&str>,
    retained: Option<&RetainedNotice>,
    urgency: DeliveryUrgency,
) -> WakeEvent {
    WakeEvent {
        source: WakeSource::Process {
            reference: terminal_uri.to_string(),
        },
        fact_kind: FACT_KIND_TERMINAL_EXIT.to_string(),
        detail_uri: Some(
            retained
                .map(|notice| notice.uri.clone())
                .unwrap_or_else(|| terminal_uri.to_string()),
        ),
        delivery: WakeDelivery::Broadcast {
            message: format_terminal_exit_message(
                slug,
                terminal_uri,
                exit_code,
                runtime_secs,
                tail,
                reason,
                retained,
            ),
        },
        urgency,
        muted: MutedDelivery::Drop,
        fact_key: None,
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn terminal_exit_event_for_test(
    slug: &str,
    terminal_uri: &str,
    retained: Option<&RetainedNotice>,
) -> WakeEvent {
    terminal_exit_event(
        slug,
        terminal_uri,
        Some(0),
        None,
        None,
        None,
        retained,
        DeliveryUrgency::Queue,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn route_terminal_exit(
    runtime: &AttentionRuntime,
    slug: &str,
    terminal_uri: &str,
    exit_code: Option<i32>,
    runtime_secs: Option<i64>,
    tail: Option<&str>,
    reason: Option<&str>,
    retained: Option<&RetainedNotice>,
) -> Result<WakeRouteAction, String> {
    route_wake_sync(
        runtime,
        terminal_exit_event(
            slug,
            terminal_uri,
            exit_code,
            runtime_secs,
            tail,
            reason,
            retained,
            DeliveryUrgency::Queue,
        ),
    )
}

#[allow(clippy::too_many_arguments)]
pub async fn route_terminal_exit_async(
    runtime: &AttentionRuntime,
    slug: &str,
    terminal_uri: &str,
    exit_code: Option<i32>,
    runtime_secs: Option<i64>,
    tail: Option<&str>,
    reason: Option<&str>,
    retained: Option<&RetainedNotice>,
) -> Result<WakeRouteAction, String> {
    route_terminal_exit_at(
        runtime,
        slug,
        terminal_uri,
        exit_code,
        runtime_secs,
        tail,
        reason,
        retained,
        DeliveryUrgency::Queue,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn route_terminal_exit_at(
    runtime: &AttentionRuntime,
    slug: &str,
    terminal_uri: &str,
    exit_code: Option<i32>,
    runtime_secs: Option<i64>,
    tail: Option<&str>,
    reason: Option<&str>,
    retained: Option<&RetainedNotice>,
    urgency: DeliveryUrgency,
) -> Result<WakeRouteAction, String> {
    route_wake(
        runtime,
        terminal_exit_event(
            slug,
            terminal_uri,
            exit_code,
            runtime_secs,
            tail,
            reason,
            retained,
            urgency,
        ),
    )
    .await
}

fn format_terminal_output_message(
    slug: &str,
    detail_uri: &str,
    phrase: &str,
    excerpt: Option<&str>,
) -> String {
    let mut out = format!(
        "[Terminal output match] `{slug}` printed the watched phrase \"{phrase}\". Read {detail_uri} for full output."
    );
    if let Some(excerpt) = excerpt.map(str::trim).filter(|e| !e.is_empty()) {
        out.push_str(&format!("\n\nMatched line:\n```\n{excerpt}\n```"));
    }
    out
}

fn terminal_output_event(
    subscriber_job_id: &str,
    subscription_id: &str,
    slug: &str,
    detail_uri: &str,
    phrase: &str,
    excerpt: Option<&str>,
) -> WakeEvent {
    WakeEvent {
        source: WakeSource::Process {
            reference: detail_uri.to_string(),
        },
        fact_kind: FACT_KIND_TERMINAL_OUTPUT.to_string(),
        detail_uri: Some(detail_uri.to_string()),
        delivery: WakeDelivery::Targeted {
            subscriber_job_id: subscriber_job_id.to_string(),
            subscription_id: Some(subscription_id.to_string()),
            sender_name: None,
            message: format_terminal_output_message(slug, detail_uri, phrase, excerpt),
            input_message_id: None,
            stored_message_id: None,
            reporter_uri: None,
        },
        urgency: DeliveryUrgency::Queue,
        muted: MutedDelivery::Drop,
        fact_key: None,
    }
}

fn route_terminal_output(
    runtime: &AttentionRuntime,
    subscriber_job_id: &str,
    subscription_id: &str,
    slug: &str,
    detail_uri: &str,
    phrase: &str,
    excerpt: Option<&str>,
) -> Result<WakeRouteAction, String> {
    route_wake_sync(
        runtime,
        terminal_output_event(
            subscriber_job_id,
            subscription_id,
            slug,
            detail_uri,
            phrase,
            excerpt,
        ),
    )
}

pub async fn route_terminal_output_async(
    runtime: &AttentionRuntime,
    subscriber_job_id: &str,
    subscription_id: &str,
    slug: &str,
    detail_uri: &str,
    phrase: &str,
    excerpt: Option<&str>,
) -> Result<WakeRouteAction, String> {
    route_wake(
        runtime,
        terminal_output_event(
            subscriber_job_id,
            subscription_id,
            slug,
            detail_uri,
            phrase,
            excerpt,
        ),
    )
    .await
}

fn terminal_slug_from_uri(uri: &str) -> &str {
    uri.rsplit("/terminal/").next().unwrap_or(uri)
}

pub fn scan_and_route_terminal_output(
    runtime: &AttentionRuntime,
    watchers: &std::sync::Arc<std::sync::Mutex<Vec<crate::services::TerminalOutputWatcher>>>,
    data: &str,
) {
    // WHY: Wake routing must not run under the terminal watcher mutex.
    let matched = {
        let Ok(mut guard) = watchers.lock() else {
            return;
        };
        if guard.is_empty() {
            return;
        }
        let mut matched = Vec::new();
        guard.retain_mut(|watcher| {
            let scan = crate::services::scan_for_phrase(&watcher.carry, data, &watcher.phrase);
            match scan.matched_excerpt {
                Some(excerpt) => {
                    matched.push((
                        watcher.job_id.clone(),
                        watcher.subscription_id.clone(),
                        watcher.terminal_uri.clone(),
                        watcher.phrase.clone(),
                        excerpt,
                    ));
                    false
                }
                None => {
                    watcher.carry = scan.carry;
                    true
                }
            }
        });
        matched
    };
    for (job_id, subscription_id, terminal_uri, phrase, excerpt) in matched {
        let slug = terminal_slug_from_uri(&terminal_uri);
        if let Err(error) = route_terminal_output(
            runtime,
            &job_id,
            &subscription_id,
            slug,
            &terminal_uri,
            &phrase,
            Some(&excerpt),
        ) {
            log::warn!("Failed to route terminal-output wake for {terminal_uri}: {error}");
        }
    }
}
