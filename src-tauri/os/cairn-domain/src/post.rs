use cairn_common::identity::display::PrincipalDisplay;
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Post {
    pub id: i64,
    pub project_id: Option<String>,
    pub title: Option<String>,
    pub content: String,
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    #[serde(default)]
    pub author_display: Option<PrincipalDisplay>,
    #[serde(default)]
    pub camp_id: Option<String>,
    #[serde(default)]
    pub camp: Option<PostCamp>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routing: Vec<PostRouting>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PostRouting {
    pub route: String,
    pub citations: Vec<String>,
    pub event: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PostCamp {
    pub slug: String,
    pub title: String,
}

#[derive(Debug, Clone)]
pub struct CreatePost {
    pub project_id: Option<String>,
    pub camp_id: Option<String>,
    pub title: Option<String>,
    pub content: String,
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PostComment {
    pub id: i64,
    pub post_id: i64,
    pub content: String,
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    #[serde(default)]
    pub author_display: Option<PrincipalDisplay>,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct CreatePostComment {
    pub post_id: i64,
    pub content: String,
    pub author: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}
