use cairn_db::scoped_tools::{self, ToolOwner, ToolRow};
use cairn_db::storage::{DbResult, LocalDb, TrackedConnection};
use cairn_uri::CairnResource;
use serde_json::{Map, Value};

use super::access::{may_access_conn, ToolAccess};
use super::definition::ToolDefinition;

#[derive(Debug, Clone)]
pub struct ToolAddress {
    pub resource: CairnResource,
    pub name: Option<String>,
}

impl ToolAddress {
    pub fn from_resource(resource: CairnResource) -> Option<Self> {
        let name = match &resource {
            CairnResource::ThreadTools { .. } | CairnResource::NodeTools { .. } => None,
            CairnResource::ThreadTool { tool, .. } | CairnResource::NodeTool { tool, .. } => {
                Some(tool.clone())
            }
            _ => return None,
        };
        Some(Self { resource, name })
    }

    async fn owner_conn(&self, conn: &TrackedConnection) -> DbResult<Option<ToolOwner>> {
        match &self.resource {
            CairnResource::ThreadTools { project, home }
            | CairnResource::ThreadTool { project, home, .. } => {
                let resolved =
                    cairn_db::lineage::resolve_thread_home_conn(conn, project, home).await?;
                Ok(resolved
                    .filter(|thread| &thread.canonical_home == home)
                    .map(|thread| ToolOwner::Thread(thread.thread_id)))
            }
            CairnResource::NodeTools {
                project,
                number,
                exec_seq,
                node_id,
            }
            | CairnResource::NodeTool {
                project,
                number,
                exec_seq,
                node_id,
                ..
            } => Ok(
                cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                    conn, project, *number, *exec_seq, node_id, None,
                )
                .await?
                .map(ToolOwner::Node),
            ),
            _ => Ok(None),
        }
    }

    pub async fn authorize(
        &self,
        db: &LocalDb,
        caller: Option<&str>,
        access: ToolAccess,
    ) -> Result<ToolOwner, String> {
        let refusal = || "This caller cannot access the scoped tool address".to_owned();
        let caller = caller.ok_or_else(refusal)?.to_owned();
        let address = self.clone();
        db.read(move |conn| {
            Box::pin(async move {
                let Some(owner) = address.owner_conn(conn).await? else {
                    return Ok(None);
                };
                Ok(may_access_conn(conn, &caller, &owner, access)
                    .await?
                    .then_some(owner))
            })
        })
        .await
        .map_err(|_| refusal())?
        .ok_or_else(refusal)
    }

    async fn snapshot(
        &self,
        db: &LocalDb,
        caller: Option<&str>,
    ) -> Result<(ToolOwner, Vec<ToolRow>), String> {
        let refusal = || "This caller cannot access the scoped tool address".to_owned();
        let caller = caller.ok_or_else(refusal)?.to_owned();
        let address = self.clone();
        let (owner, rows) = db
            .read(move |conn| {
                Box::pin(async move {
                    let Some(owner) = address.owner_conn(conn).await? else {
                        return Ok(None);
                    };
                    if !may_access_conn(conn, &caller, &owner, ToolAccess::IncludeReportingChildren)
                        .await?
                    {
                        return Ok(None);
                    }
                    let rows =
                        scoped_tools::read_conn(conn, &owner, address.name.as_deref()).await?;
                    Ok(Some((owner, rows)))
                })
            })
            .await
            .map_err(|_| refusal())?
            .ok_or_else(refusal)?;
        if let Some(name) = self.name.as_ref().filter(|_| rows.is_empty()) {
            return Err(format!("Tool '{name}' not found"));
        }
        Ok((owner, rows))
    }

    pub async fn read(&self, db: &LocalDb, caller: Option<&str>) -> Result<Vec<ToolRow>, String> {
        Ok(self.snapshot(db, caller).await?.1)
    }

    pub async fn load_item(
        &self,
        db: &LocalDb,
        caller: Option<&str>,
    ) -> Result<(ToolOwner, ToolRow), String> {
        self.item_name()?;
        let (owner, rows) = self.snapshot(db, caller).await?;
        let row = rows.into_iter().next().ok_or("Tool not found")?;
        Ok((owner, row))
    }

    pub async fn create(
        &self,
        db: &LocalDb,
        caller: Option<&str>,
        fields: Map<String, Value>,
    ) -> Result<ToolRow, String> {
        let owner = self.authorize(db, caller, ToolAccess::OwnerOnly).await?;
        let name = self.item_name()?;
        let definition = ToolDefinition::parse(fields)?;
        scoped_tools::create(db, &owner, name, encode(definition)?).await
    }

    pub async fn patch(
        &self,
        db: &LocalDb,
        caller: Option<&str>,
        fields: Map<String, Value>,
    ) -> Result<ToolRow, String> {
        let owner = self.authorize(db, caller, ToolAccess::OwnerOnly).await?;
        let name = self.item_name()?;
        scoped_tools::patch(db, &owner, name, move |previous| {
            let previous: ToolDefinition =
                serde_json::from_value(previous).map_err(|error| error.to_string())?;
            encode(previous.patched(fields.clone())?)
        })
        .await
    }

    pub async fn delete(&self, db: &LocalDb, caller: Option<&str>) -> Result<(), String> {
        let owner = self.authorize(db, caller, ToolAccess::OwnerOnly).await?;
        scoped_tools::delete(db, &owner, self.item_name()?).await
    }

    fn item_name(&self) -> Result<&str, String> {
        let name = self
            .name
            .as_deref()
            .ok_or("A tool mutation requires an item address")?;
        cairn_uri::validate_tool_name(name)?;
        Ok(name)
    }
}

fn encode(definition: ToolDefinition) -> Result<Value, String> {
    serde_json::to_value(definition).map_err(|error| error.to_string())
}
