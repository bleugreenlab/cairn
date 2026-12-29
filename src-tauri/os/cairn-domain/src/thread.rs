use serde::{Deserialize, Serialize};

// WHY: the spellings must match the threads.status CHECK constraint.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ThreadStatus {
    #[default]
    Active,
    Closed,
}

impl ThreadStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            ThreadStatus::Active => "active",
            ThreadStatus::Closed => "closed",
        }
    }

    pub fn is_active(self) -> bool {
        self == ThreadStatus::Active
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "active" => Ok(ThreadStatus::Active),
            "closed" => Ok(ThreadStatus::Closed),
            other => Err(format!(
                "thread status must be active or closed, not '{other}'"
            )),
        }
    }
}

impl std::fmt::Display for ThreadStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Thread {
    pub id: String,
    pub project_id: String,
    pub name: String,
    pub jurisdiction: Option<String>,
    pub status: ThreadStatus,
    pub attention: String,
    pub definition: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    // WHY: computed over every child, not the listed page, so list windows do not move it.
    #[serde(default)]
    pub last_child_activity_at: Option<i64>,
    #[serde(default)]
    pub active_child_count: i64,
    #[serde(default)]
    pub parent_thread_id: Option<String>,
    #[serde(default)]
    pub parent_name: Option<String>,
    #[serde(default)]
    pub is_root: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateThread {
    pub project_id: String,
    #[serde(default)]
    pub name: Option<String>,
    pub jurisdiction: Option<String>,
    pub definition: Option<String>,
    pub model: Option<crate::ModelSelection>,
    #[serde(default)]
    pub parent_thread_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateThread {
    pub id: String,
    pub name: Option<String>,
    pub jurisdiction: Option<Option<String>>,
    pub definition: Option<Option<String>>,
    #[serde(default)]
    pub status: Option<ThreadStatus>,
    #[serde(default)]
    pub model: Option<crate::ModelSelection>,
}
