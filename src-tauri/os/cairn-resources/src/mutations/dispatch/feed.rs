//! `patch cairn:~/feed {ack}` or `{skipToNow:true}` — the two ways a reading
//! position moves.
//!
//! Neither names a position. An acknowledgement carries a token, and the storage
//! layer advances only to what the server recorded that token having shown. A
//! skip declares that everything up to now is passed over, and the server picks
//! "now".

use super::super::build_failure;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::internal::storage::{FeedAck, FeedHome, FeedSkip};
use cairn_uri::CairnResource;

/// What one feed patch asks for.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum FeedMove<'a> {
    Acknowledge(&'a str),
    SkipToNow,
}

/// The whole of what a feed patch may carry: exactly one of `ack` (the token
/// the last read returned) or `skipToNow: true`.
///
/// An unknown key is refused rather than ignored: the shape that would carry a
/// caller-chosen position is exactly the shape that must never be accepted
/// quietly.
pub(super) fn feed_move(payload: &serde_json::Value) -> Result<FeedMove<'_>, String> {
    let object = payload
        .as_object()
        .ok_or_else(|| "payload must be an object".to_string())?;
    if let Some(key) = object
        .keys()
        .find(|key| !matches!(key.as_str(), "ack" | "skipToNow"))
    {
        return Err(format!(
            "unsupported feed payload key: {key}; a feed accepts either the ack token its last \
             read returned or skipToNow:true, and never a position"
        ));
    }
    match (object.get("ack"), object.get("skipToNow")) {
        (Some(_), Some(_)) => Err(
            "payload carries both ack and skipToNow; send one: ack to acknowledge the page just \
             read, or skipToNow:true to pass over everything up to now"
                .to_string(),
        ),
        (Some(ack), None) => ack
            .as_str()
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .map(FeedMove::Acknowledge)
            .ok_or_else(|| {
                "payload.ack must be the non-empty token this home's last feed read returned"
                    .to_string()
            }),
        (None, Some(serde_json::Value::Bool(true))) => Ok(FeedMove::SkipToNow),
        (None, Some(_)) => {
            Err("payload.skipToNow must be true; to stay where you are, send nothing".to_string())
        }
        (None, None) => Err(
            "payload needs ack (the token this home's last feed read returned) or skipToNow:true"
                .to_string(),
        ),
    }
}

fn skip_summary(skip: FeedSkip) -> String {
    match skip.skipped {
        0 => "Nothing to skip; the feed is already at now.".to_string(),
        1 => format!(
            "Skipped 1 post, through post {}. It stays in cairn://posts and in search \
             (cairn:@/search?q=...&kind=post).",
            skip.to
        ),
        skipped => format!(
            "Skipped {skipped} posts, through post {}. They stay in cairn://posts and in search \
             (cairn:@/search?q=...&kind=post).",
            skip.to
        ),
    }
}

/// Only a home may skip its own feed, and the desktop operator may skip any.
///
/// An acknowledgement is bounded by its token, which only the home that read
/// the page holds. A skip carries no token, so without this any caller could
/// pass over another home's whole queue by addressing its feed canonically.
/// The caller's home comes from its authenticated run, never from the payload,
/// and is resolved through the same resolver as the target, so a renamed
/// thread or a task compares by the cursor it is keyed by.
async fn authorize_skip(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    target: &FeedHome,
) -> Result<(), String> {
    if request.is_desktop_operator() {
        return Ok(());
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err(
            "Skipping a feed to now needs the home's own authenticated run or the desktop operator"
                .to_string(),
        );
    }
    let caller =
        cairn_core::internal::mcp::handlers::run_context::authenticated_agent(&orch.db, request)
            .await?;
    // A thread home's `feed` parses as a thread descendant, exactly as the
    // target did before dispatch, so it takes the same delegation to `HomeFeed`.
    let own_feed = format!("{}/feed", caller.home);
    let Some(CairnResource::HomeFeed {
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    }) = cairn_uri::parse_uri(&own_feed)
        .map(cairn_uri::delegate_thread_descendant)
        .transpose()?
    else {
        return Err(format!("Your home {} has no feed to skip", caller.home));
    };
    let routed = orch.db.for_project(&project).await;
    let own = crate::feed::resolve_feed_home(
        &orch.db.local,
        &routed,
        &project,
        number,
        exec_seq,
        &node_id,
        task_name.as_deref(),
    )
    .await?;
    if (own.kind, own.id.as_str()) == (target.kind, target.id.as_str()) {
        Ok(())
    } else {
        Err(format!(
            "Only a home can skip its own feed to now, and this is not {}'s feed. Skip yours with \
             write({{changes:[{{target:\"cairn:~/feed\",mode:\"patch\",payload:{{skipToNow:true}}}}]}}).",
            caller.home
        ))
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let CairnResource::HomeFeed {
        project,
        number,
        exec_seq,
        node_id,
        task_name,
    } = resource
    else {
        return Ok(None);
    };
    if item.mode != ChangeMode::Patch {
        return Ok(None);
    }

    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
    let requested = feed_move(payload).map_err(|error| build_failure(index, item, error))?;

    // Resolved read-only, and only for the ADDRESSED home: a token minted
    // elsewhere finds no outstanding issuance here and moves nothing.
    let routed = orch.db.for_project(project).await;
    let home = crate::feed::resolve_feed_home(
        &orch.db.local,
        &routed,
        project,
        *number,
        *exec_seq,
        node_id,
        task_name.as_deref(),
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    if requested == FeedMove::SkipToNow {
        authorize_skip(orch, request, &home)
            .await
            .map_err(|error| build_failure(index, item, error))?;
    }

    if dry_run {
        return Ok(Some(
            match requested {
                FeedMove::Acknowledge(_) => "Would acknowledge this home's feed page",
                FeedMove::SkipToNow => "Would skip this home's feed to now",
            }
            .to_string(),
        ));
    }

    // Fail closed: only a committed cursor transaction is reported as a move.
    let summary = match requested {
        FeedMove::Acknowledge(token) => match orch
            .db
            .local
            .acknowledge_feed(&home, token)
            .await
            .map_err(|error| build_failure(index, item, error.to_string()))?
        {
            FeedAck::Advanced { from, to } => {
                format!("Acknowledged feed through post {to} (was {from})")
            }
            FeedAck::AlreadyAcknowledged { at } => {
                format!("Feed already acknowledged through post {at}; nothing to do")
            }
            FeedAck::Rejected(reason) => return Err(build_failure(index, item, reason)),
        },
        FeedMove::SkipToNow => skip_summary(
            orch.db
                .local
                .skip_feed_to_now(&home)
                .await
                .map_err(|error| build_failure(index, item, error.to_string()))?,
        ),
    };
    Ok(Some(summary))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_feed_patch_is_exactly_one_of_ack_or_skip_to_now() {
        assert_eq!(
            feed_move(&json!({"ack": " river token music access "})),
            Ok(FeedMove::Acknowledge("river token music access"))
        );
        assert_eq!(
            feed_move(&json!({"skipToNow": true})),
            Ok(FeedMove::SkipToNow)
        );
        for (payload, names) in [
            (json!({"ack": "a b c d", "skipToNow": true}), "both"),
            (json!({}), "skipToNow:true"),
            (json!({"skipToNow": false}), "must be true"),
            (json!({"skipToNow": "true"}), "must be true"),
            (json!({"ack": "  "}), "non-empty"),
            (json!({"ack": 42}), "non-empty"),
            (json!("tok"), "object"),
            (json!({"ack": "a b c d", "through": 12}), "through"),
            (json!({"position": 12}), "position"),
        ] {
            let error = feed_move(&payload).unwrap_err();
            assert!(error.contains(names), "{payload}: {error}");
        }
    }

    /// A skip through the real dispatcher: a home may skip its own feed at
    /// its canonical address, may not skip another home's, and the desktop
    /// operator may skip any. An acknowledgement stays bounded by its token.
    #[tokio::test]
    async fn only_the_home_itself_or_the_operator_may_skip_its_feed() {
        use super::super::thread_adoption_tests::{add_thread, request, thread_run};
        use cairn_common::protocol::DispatchOrigin;
        use cairn_core::internal::execution::gates::sweep::testing::env;

        let env = env("feed-skip-owner.db").await;
        add_thread(&env, "ta", "alpha").await;
        add_thread(&env, "tb", "beta").await;
        thread_run(&env, "run-alpha", Some("ta"), None).await;
        let skip = |target: &str| ChangeItem {
            target: target.to_string(),
            mode: ChangeMode::Patch,
            payload: Some(json!({"skipToNow": true})),
        };
        async fn send(
            env: &cairn_core::internal::execution::gates::sweep::testing::Env,
            call: McpCallbackRequest,
            item: ChangeItem,
        ) -> Result<String, String> {
            crate::mutations::dispatch_resource_change(&env.orch, &call, 0, &item, false)
                .await
                .map(|change| change.summary)
                .map_err(|failure| failure.error)
        }

        let foreign = send(
            &env,
            request(Some("run-alpha")),
            skip("cairn://p/prj/beta/feed"),
        )
        .await
        .unwrap_err();
        assert!(
            foreign.contains("Only a home can skip its own feed"),
            "{foreign}"
        );
        assert!(env
            .db
            .query_opt(
                "SELECT 1 FROM feed_cursors WHERE home_id = 'tb'",
                (),
                |row| {
                    use cairn_core::internal::storage::RowExt;
                    row.i64(0)
                }
            )
            .await
            .unwrap()
            .is_none());

        send(
            &env,
            request(Some("run-alpha")),
            skip("cairn://p/prj/alpha/feed"),
        )
        .await
        .unwrap();
        assert!(send(&env, request(None), skip("cairn://p/prj/alpha/feed"))
            .await
            .is_err());

        let mut operator = request(None);
        operator.origin = Some(DispatchOrigin::DesktopOperator);
        send(&env, operator, skip("cairn://p/prj/beta/feed"))
            .await
            .unwrap();

        // The acknowledgement path is unchanged: a foreign token moves nothing.
        let ack = ChangeItem {
            target: "cairn://p/prj/beta/feed".to_string(),
            mode: ChangeMode::Patch,
            payload: Some(json!({"ack": "river token music access"})),
        };
        assert!(send(&env, request(Some("run-alpha")), ack).await.is_err());
    }

    #[test]
    fn the_skip_reply_says_what_it_passed_and_where_it_still_lives() {
        assert_eq!(
            skip_summary(FeedSkip {
                from: 396,
                to: 1231,
                skipped: 835
            }),
            "Skipped 835 posts, through post 1231. They stay in cairn://posts and in search \
             (cairn:@/search?q=...&kind=post)."
        );
        assert_eq!(
            skip_summary(FeedSkip {
                from: 1231,
                to: 1231,
                skipped: 0
            }),
            "Nothing to skip; the feed is already at now."
        );
    }
}
