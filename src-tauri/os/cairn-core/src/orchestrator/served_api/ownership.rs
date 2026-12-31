use cairn_common::standing_grant::HolderFacts;
use cairn_db::storage::served_api::{self as store, ClientMinter, MintedFor};

use crate::authorization;
use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;

pub async fn minter(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<ClientMinter>, String> {
    let Some(facts) = caller(orch, request).await? else {
        return Ok(None);
    };
    let minted_for = match (facts.issue, facts.thread_id) {
        (Some(issue), _) => MintedFor::Issue(issue.issue_id),
        (None, Some(thread_id)) => MintedFor::Thread(thread_id),
        (None, None) => return Ok(None),
    };
    Ok(Some(ClientMinter {
        minted_for,
        principal: authorization::mutation_principal(orch, request).await?,
    }))
}

pub async fn caller_owns_all(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    client_ids: &[&str],
) -> Result<bool, String> {
    let Some(facts) = caller(orch, request).await? else {
        return Ok(false);
    };
    for id in client_ids {
        let minter = store::client_minter(&orch.db.local, id)
            .await
            .map_err(|error| format!("could not read who minted client {id}: {error}"))?;
        let Some(minter) = minter else {
            return Ok(false);
        };
        if !owns(orch, &facts, &minter.minted_for).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn owns(
    orch: &Orchestrator,
    facts: &HolderFacts,
    minted_for: &MintedFor,
) -> Result<bool, String> {
    match minted_for {
        MintedFor::Thread(thread_id) => Ok(facts.thread_id.as_ref() == Some(thread_id)),
        MintedFor::Issue(issue_id) => {
            if let Some(issue) = &facts.issue {
                return Ok(issue.issue_id == *issue_id);
            }
            let Some(thread_id) = &facts.thread_id else {
                return Ok(false);
            };
            Ok(parent_thread(orch, issue_id).await?.as_ref() == Some(thread_id))
        }
    }
}

async fn parent_thread(orch: &Orchestrator, issue_id: &str) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, issue_id)
        .await
        .map_err(|error| error.to_string())?;
    let id = issue_id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT 1 FROM issues WHERE id = ?1", (id.as_str(),))
                .await?;
            let exists = rows.next().await?.is_some();
            drop(rows);
            if !exists {
                return Ok(None);
            }
            Ok(cairn_db::lineage::issue_parent_thread_conn(conn, &id)
                .await?
                .map(|(thread_id, _)| thread_id))
        })
    })
    .await
    .map_err(|error| format!("could not read the parent thread of issue {issue_id}: {error}"))
}

async fn caller(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<HolderFacts>, String> {
    if request.row_write_origin().is_some() {
        return Ok(None);
    }
    let Some(run_id) = request.run_id.clone().filter(|run| !run.is_empty()) else {
        return Ok(None);
    };
    // WHY: a delegated service run resolves to the thread it acts for, which would own its keys.
    if orch.project_services.runs.get(&run_id).is_some() {
        return Ok(None);
    }
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, &run_id)
        .await
        .map_err(|error| error.to_string())?;
    db.read(move |conn| {
        let run_id = run_id.clone();
        Box::pin(async move { authorization::holder::holder_facts_conn(conn, &run_id).await })
    })
    .await
    .map_err(|error| format!("could not read what the calling run acts for: {error}"))
}
