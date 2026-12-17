use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitIdentity {
    pub id: String,
    pub label: String,
    pub name: String,
    pub email: String,
    pub sort_order: i32,
}
