use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;
use cairn_common::identity::PrincipalRef;

pub const MODEL_REQUEST_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedApiClient {
    pub id: String,
    pub workspace_id: String,
    pub name: String,
    pub key_hash: String,
    pub key_hint: Option<String>,
    pub source: String,
    pub created_at: i64,
    pub revoked_at: Option<i64>,
    pub revoked_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MintedFor {
    Thread(String),
    Issue(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientMinter {
    pub minted_for: MintedFor,
    pub principal: PrincipalRef,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientRevocation {
    pub client_id: String,
    pub workspace_id: String,
    pub principal: PrincipalRef,
    pub revoked_at: i64,
    pub revoked_by: String,
    pub requested_by: Option<PrincipalRef>,
}

fn principal_json(principal: &PrincipalRef) -> DbResult<String> {
    serde_json::to_string(principal).map_err(|error| DbError::Row(error.to_string()))
}

fn principal_from_json(json: &str) -> DbResult<PrincipalRef> {
    serde_json::from_str(json).map_err(|error| DbError::Row(error.to_string()))
}

const CLIENT_COLUMNS: &str =
    "id,workspace_id,name,key_hash,key_hint,source,created_at,revoked_at,revoked_by";

fn client_from_row(row: &crate::turso::Row) -> DbResult<ServedApiClient> {
    Ok(ServedApiClient {
        id: row.text(0)?,
        workspace_id: row.text(1)?,
        name: row.text(2)?,
        key_hash: row.text(3)?,
        key_hint: row.opt_text(4)?,
        source: row.text(5)?,
        created_at: row.i64(6)?,
        revoked_at: row.opt_i64(7)?,
        revoked_by: row.opt_text(8)?,
    })
}

pub async fn insert_served_api_clients(
    db: &LocalDb,
    clients: Vec<ServedApiClient>,
) -> DbResult<()> {
    db.write(move |conn| {
        let clients = clients.clone();
        Box::pin(async move {
            for client in clients {
                conn.execute(
                    &format!(
                        "INSERT INTO served_api_clients ({CLIENT_COLUMNS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)"
                    ),
                    params![
                        client.id,
                        client.workspace_id,
                        client.name,
                        client.key_hash,
                        client.key_hint,
                        client.source,
                        client.created_at,
                        client.revoked_at,
                        client.revoked_by
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

pub async fn insert_minted_client(
    db: &LocalDb,
    client: &ServedApiClient,
    minter: Option<&ClientMinter>,
) -> DbResult<()> {
    let Some(minter) = minter else {
        return insert_served_api_clients(db, vec![client.clone()]).await;
    };
    let (thread, issue) = match &minter.minted_for {
        MintedFor::Thread(id) => (Some(id.clone()), None),
        MintedFor::Issue(id) => (None, Some(id.clone())),
    };
    db.execute(
        format!(
            "INSERT INTO served_api_clients ({CLIENT_COLUMNS},minted_for_thread_id,minted_for_issue_id,minter_principal_json)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)"
        ),
        params![
            client.id.clone(), client.workspace_id.clone(), client.name.clone(),
            client.key_hash.clone(), client.key_hint.clone(), client.source.clone(),
            client.created_at, client.revoked_at, client.revoked_by.clone(),
            thread, issue, principal_json(&minter.principal)?
        ],
    )
    .await?;
    Ok(())
}

pub async fn client_minter(db: &LocalDb, id: &str) -> DbResult<Option<ClientMinter>> {
    let stored = db
        .query_all(
            "SELECT minted_for_thread_id,minted_for_issue_id,minter_principal_json
               FROM served_api_clients WHERE id = ?1",
            (id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await?;
    let Some((thread, issue, Some(principal))) = stored.into_iter().next() else {
        return Ok(None);
    };
    let minted_for = match (thread, issue) {
        (Some(thread), None) => MintedFor::Thread(thread),
        (None, Some(issue)) => MintedFor::Issue(issue),
        _ => return Ok(None),
    };
    Ok(Some(ClientMinter {
        minted_for,
        principal: principal_from_json(&principal)?,
    }))
}

pub async fn client_revoke_requester(db: &LocalDb, id: &str) -> DbResult<Option<PrincipalRef>> {
    db.query_all(
        "SELECT revoke_requested_by_json FROM served_api_clients WHERE id = ?1",
        (id.to_string(),),
        |row| row.opt_text(0),
    )
    .await?
    .into_iter()
    .next()
    .flatten()
    .map(|json| principal_from_json(&json))
    .transpose()
}

pub async fn insert_local_enrollment(
    db: &LocalDb,
    client: &ServedApiClient,
    agent: &str,
    provenance: &cairn_common::authorization::AuthorityProvenance,
) -> DbResult<()> {
    let provenance = serde_json::to_string(provenance)
        .map_err(|error| super::DbError::Row(error.to_string()))?;
    db.execute(
        format!(
            "INSERT INTO served_api_clients ({CLIENT_COLUMNS},enrollment_agent,enrollment_provenance_json)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)"
        ),
        params![
            client.id.clone(), client.workspace_id.clone(), client.name.clone(),
            client.key_hash.clone(), client.key_hint.clone(), client.source.clone(),
            client.created_at, client.revoked_at, client.revoked_by.clone(), agent, provenance
        ],
    )
    .await?;
    Ok(())
}

pub async fn local_enrollments(
    db: &LocalDb,
    workspace_id: &str,
    agent: &str,
    live_only: bool,
) -> DbResult<Vec<ServedApiClient>> {
    let condition = if live_only {
        " AND revoked_at IS NULL"
    } else {
        ""
    };
    db.query_all(
        format!(
            "SELECT {CLIENT_COLUMNS} FROM served_api_clients
                 WHERE workspace_id = ?1 AND enrollment_agent = ?2{condition}"
        ),
        (workspace_id.to_string(), agent.to_string()),
        client_from_row,
    )
    .await
}

pub async fn enrollment_provenance(
    db: &LocalDb,
    id: &str,
) -> DbResult<Option<cairn_common::authorization::AuthorityProvenance>> {
    let stored = db
        .query_all(
            "SELECT enrollment_provenance_json FROM served_api_clients WHERE id = ?1",
            (id.to_string(),),
            |row| row.opt_text(0),
        )
        .await?;
    stored
        .into_iter()
        .next()
        .flatten()
        .map(|json| {
            serde_json::from_str(&json).map_err(|error| super::DbError::Row(error.to_string()))
        })
        .transpose()
}

pub async fn rename_local_enrollment(db: &LocalDb, id: &str, name: &str) -> DbResult<bool> {
    Ok(db
        .execute(
            "UPDATE served_api_clients SET name = ?2
         WHERE id = ?1 AND enrollment_agent IS NOT NULL AND revoked_at IS NULL",
            params![id, name],
        )
        .await?
        > 0)
}

pub async fn rotate_local_enrollment(
    db: &LocalDb,
    client: ServedApiClient,
    old_hash: String,
    event: super::authority::NewAuthorizationEvent,
) -> DbResult<bool> {
    db.write(move |conn| {
        let (client, old_hash, event) = (client.clone(), old_hash.clone(), event.clone());
        Box::pin(async move {
            let changed = conn.execute(
                "UPDATE served_api_clients SET name = ?2, key_hash = ?3, key_hint = ?4
                 WHERE id = ?1 AND enrollment_agent IS NOT NULL AND revoked_at IS NULL AND key_hash = ?5",
                params![client.id, client.name, client.key_hash, client.key_hint, old_hash],
            ).await?;
            if changed > 0 {
                super::authority::append_event_conn(conn, &event).await?;
            }
            Ok(changed > 0)
        })
    }).await
}

pub async fn list_served_api_clients(
    db: &LocalDb,
    workspace_id: &str,
) -> DbResult<Vec<ServedApiClient>> {
    db.query_all(
        format!(
            "SELECT {CLIENT_COLUMNS} FROM served_api_clients WHERE workspace_id = ?1 ORDER BY name, created_at"
        ),
        (workspace_id.to_string(),),
        client_from_row,
    )
    .await
}

pub async fn find_served_api_client_by_hash(
    db: &LocalDb,
    workspace_id: &str,
    key_hash: &str,
) -> DbResult<Option<ServedApiClient>> {
    Ok(db
        .query_all(
            format!(
                "SELECT {CLIENT_COLUMNS} FROM served_api_clients WHERE key_hash = ?1 AND workspace_id = ?2"
            ),
            (key_hash.to_string(), workspace_id.to_string()),
            client_from_row,
        )
        .await?
        .into_iter()
        .next())
}

pub async fn insert_live_client_grant(
    db: &LocalDb,
    client_id: &str,
    grant: &cairn_common::authorization::AuthorityGrant,
) -> DbResult<bool> {
    let (client_id, grant) = (client_id.to_string(), grant.clone());
    db.write(move |conn| {
        let (client_id, grant) = (client_id.clone(), grant.clone());
        Box::pin(async move {
            // WHY: writing the client's row makes this collide with a concurrent revoke; a read would not.
            let live = conn
                .execute(
                    "UPDATE served_api_clients SET name = name WHERE id = ?1 AND revoked_at IS NULL",
                    params![client_id.as_str()],
                )
                .await?
                > 0;
            if live {
                super::authority::insert_grant_conn(conn, &grant).await?;
            }
            Ok(live)
        })
    })
    .await
}

pub async fn revoke_served_api_client(
    db: &LocalDb,
    revocation: ClientRevocation,
) -> DbResult<bool> {
    let requested_by = revocation
        .requested_by
        .as_ref()
        .map(principal_json)
        .transpose()?;
    db.write(move |conn| {
        let (revocation, requested_by) = (revocation.clone(), requested_by.clone());
        Box::pin(async move {
            let changed = conn
                .execute(
                    "UPDATE served_api_clients
                        SET revoked_at = ?2, revoked_by = ?3, revoke_requested_by_json = ?4
                      WHERE id = ?1 AND revoked_at IS NULL",
                    params![
                        revocation.client_id.as_str(),
                        revocation.revoked_at,
                        revocation.revoked_by.as_str(),
                        requested_by
                    ],
                )
                .await?;
            if changed > 0 {
                super::authority::revoke_external_standing_grants_conn(
                    conn,
                    &revocation.workspace_id,
                    &revocation.principal,
                    &revocation.revoked_by,
                    revocation.revoked_at,
                )
                .await?;
            }
            Ok(changed > 0)
        })
    })
    .await
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct ModelRequestRow {
    pub id: String,
    pub ts: i64,
    pub door: String,
    pub client_id: Option<String>,
    pub principal_json: Option<String>,
    pub appearance_json: Option<String>,
    pub model_asked: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub account_id: Option<String>,
    pub sent_model: Option<String>,
    pub status: i64,
    pub stream: bool,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub cost: Option<f64>,
    pub latency_ms: i64,
    pub wait_ms: Option<i64>,
    pub upstream_request_id: Option<String>,
    pub grant_id: Option<String>,
    pub outcome: String,
    pub detail: Option<String>,
}

const REQUEST_COLUMNS: &str = "id,ts,door,client_id,principal_json,appearance_json,model_asked,model,provider,account_id,sent_model,status,stream,input_tokens,output_tokens,cached_tokens,cost,latency_ms,wait_ms,upstream_request_id,grant_id,outcome,detail";

fn request_from_row(row: &crate::turso::Row) -> DbResult<ModelRequestRow> {
    Ok(ModelRequestRow {
        id: row.text(0)?,
        ts: row.i64(1)?,
        door: row.text(2)?,
        client_id: row.opt_text(3)?,
        principal_json: row.opt_text(4)?,
        appearance_json: row.opt_text(5)?,
        model_asked: row.opt_text(6)?,
        model: row.opt_text(7)?,
        provider: row.opt_text(8)?,
        account_id: row.opt_text(9)?,
        sent_model: row.opt_text(10)?,
        status: row.i64(11)?,
        stream: row.i64(12)? != 0,
        input_tokens: row.opt_i64(13)?,
        output_tokens: row.opt_i64(14)?,
        cached_tokens: row.opt_i64(15)?,
        cost: row.opt_f64(16)?,
        latency_ms: row.i64(17)?,
        wait_ms: row.opt_i64(18)?,
        upstream_request_id: row.opt_text(19)?,
        grant_id: row.opt_text(20)?,
        outcome: row.text(21)?,
        detail: row.opt_text(22)?,
    })
}

pub async fn insert_model_request(db: &LocalDb, row: ModelRequestRow) -> DbResult<()> {
    db.write(move |conn| {
        let row = row.clone();
        Box::pin(async move {
            conn.execute(
                &format!(
                    "INSERT INTO model_requests ({REQUEST_COLUMNS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)"
                ),
                params![
                    row.id,
                    row.ts,
                    row.door,
                    row.client_id,
                    row.principal_json,
                    row.appearance_json,
                    row.model_asked,
                    row.model,
                    row.provider,
                    row.account_id,
                    row.sent_model,
                    row.status,
                    i64::from(row.stream),
                    row.input_tokens,
                    row.output_tokens,
                    row.cached_tokens,
                    row.cost,
                    row.latency_ms,
                    row.wait_ms,
                    row.upstream_request_id,
                    row.grant_id,
                    row.outcome,
                    row.detail
                ],
            )
            .await?;
            conn.execute(
                "DELETE FROM model_requests WHERE ts < ?1",
                params![row.ts - MODEL_REQUEST_RETENTION_MS],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

pub async fn list_model_requests(
    db: &LocalDb,
    since_ms: i64,
    client_id: Option<&str>,
    limit: Option<usize>,
) -> DbResult<Vec<ModelRequestRow>> {
    let limit = super::sql_limit(limit);
    match client_id {
        Some(client) => {
            db.query_all(
                format!(
                    "SELECT {REQUEST_COLUMNS} FROM model_requests WHERE client_id = ?1 AND ts >= ?2 ORDER BY ts DESC LIMIT ?3"
                ),
                (client.to_string(), since_ms, limit),
                request_from_row,
            )
            .await
        }
        None => {
            db.query_all(
                format!(
                    "SELECT {REQUEST_COLUMNS} FROM model_requests WHERE ts >= ?1 ORDER BY ts DESC LIMIT ?2"
                ),
                (since_ms, limit),
                request_from_row,
            )
            .await
        }
    }
}

pub async fn last_model_request_by_client(db: &LocalDb) -> DbResult<Vec<(String, i64)>> {
    db.query_all(
        "SELECT client_id, MAX(ts) FROM model_requests WHERE client_id IS NOT NULL GROUP BY client_id",
        (),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(id: &str, name: &str, hash_digit: char) -> ServedApiClient {
        ServedApiClient {
            id: id.into(),
            workspace_id: "default".into(),
            name: name.into(),
            key_hash: hash_digit.to_string().repeat(64),
            key_hint: None,
            source: "imported:bgllm".into(),
            created_at: 1,
            revoked_at: None,
            revoked_by: None,
        }
    }

    fn revocation(id: &str, revoked_at: i64) -> ClientRevocation {
        ClientRevocation {
            client_id: id.into(),
            workspace_id: "default".into(),
            principal: PrincipalRef::External {
                provider: "cairn-api".into(),
                namespace: "default".into(),
                id: id.into(),
            },
            revoked_at,
            revoked_by: "operator".into(),
            requested_by: None,
        }
    }

    #[tokio::test]
    async fn clients_insert_whole_list_and_revoke() {
        let db = super::super::migrated_test_db("served-api-clients.db").await;
        insert_served_api_clients(
            &db,
            vec![client("cli_a", "dig", 'a'), client("cli_b", "sitrep", 'b')],
        )
        .await
        .unwrap();
        assert!(insert_served_api_clients(
            &db,
            vec![client("cli_c", "tm-llm", 'c'), client("cli_d", "ha", 'a')]
        )
        .await
        .is_err());
        assert!(
            insert_served_api_clients(&db, vec![client("cli_e", "dig", 'e')])
                .await
                .is_err()
        );
        let listed = list_served_api_clients(&db, "default").await.unwrap();
        assert_eq!(
            listed.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(),
            ["cli_a", "cli_b"]
        );
        assert!(revoke_served_api_client(&db, revocation("cli_a", 5))
            .await
            .unwrap());
        assert!(!revoke_served_api_client(&db, revocation("cli_a", 6))
            .await
            .unwrap());
        insert_served_api_clients(&db, vec![client("cli_f", "dig", 'f')])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_local_enrollment_slot_is_unique_across_different_names() {
        let db = super::super::migrated_test_db("served-api-slot.db").await;
        let first = client("cli_a", "first", 'a');
        let second = client("cli_b", "second", 'b');
        let provenance = cairn_common::authorization::AuthorityProvenance {
            issuer: "fixture".into(),
            decision_actor: None,
            appearance_snapshot: None,
            approver: None,
            request_uri: None,
            node_uri: None,
            rationale: None,
            delegated_from: Vec::new(),
        };
        let (first_result, second_result) = tokio::join!(
            insert_local_enrollment(&db, &first, "claude", &provenance),
            insert_local_enrollment(&db, &second, "claude", &provenance),
        );
        assert_ne!(first_result.is_ok(), second_result.is_ok());
        let (winner, loser) = if first_result.is_ok() {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(
            local_enrollments(&db, "default", "claude", true)
                .await
                .unwrap(),
            vec![winner.clone()]
        );
        assert!(revoke_served_api_client(&db, revocation(&winner.id, 4))
            .await
            .unwrap());
        insert_local_enrollment(&db, &loser, "claude", &provenance)
            .await
            .unwrap();
        assert_eq!(
            local_enrollments(&db, "default", "claude", true)
                .await
                .unwrap(),
            vec![loser]
        );
        assert_eq!(
            local_enrollments(&db, "default", "claude", false)
                .await
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn request_rows_list_by_client_and_age_out() {
        let db = super::super::migrated_test_db("model-requests.db").await;
        let row = |id: &str, ts: i64, client: Option<&str>| ModelRequestRow {
            id: id.into(),
            ts,
            door: "chat".into(),
            client_id: client.map(str::to_string),
            status: 200,
            outcome: "answered".into(),
            ..Default::default()
        };
        let now = MODEL_REQUEST_RETENTION_MS * 2;
        insert_model_request(&db, row("old", 1, Some("cli_a")))
            .await
            .unwrap();
        insert_model_request(&db, row("r1", now - 10, Some("cli_a")))
            .await
            .unwrap();
        insert_model_request(&db, row("r2", now, Some("cli_b")))
            .await
            .unwrap();
        let all = list_model_requests(&db, 0, None, Some(100)).await.unwrap();
        assert_eq!(
            all.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["r2", "r1"]
        );
        let a = list_model_requests(&db, 0, Some("cli_a"), Some(100))
            .await
            .unwrap();
        assert_eq!(a.len(), 1);
        let last = last_model_request_by_client(&db).await.unwrap();
        assert!(last.contains(&("cli_b".to_string(), now)));
    }
}
