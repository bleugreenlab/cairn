#[derive(Debug, Clone)]
pub struct DbRecipeNode {
    pub id: String,
    pub recipe_id: String,
    pub node_type: String,
    pub name: String,
    pub position_x: f32,
    pub position_y: f32,
    pub config: Option<String>,
    pub created_at: i32,
    pub updated_at: i32,
    pub parent_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DbRecipeEdge {
    pub id: String,
    pub recipe_id: String,
    pub edge_type: String,
    pub source_node_id: String,
    pub source_handle: String,
    pub target_node_id: String,
    pub target_handle: String,
    pub created_at: i32,
}
