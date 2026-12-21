use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum LeaseAudience {
    // WHY: Compared on the host alone: a bearer is scoped by who can read it, and every path on one
    // host can.
    HttpsOrigin { host: String },
    Process { role: String },
    Executor { executor_id: String },
}

impl LeaseAudience {
    pub fn https(host: impl AsRef<str>) -> Self {
        Self::HttpsOrigin {
            host: host.as_ref().trim().to_ascii_lowercase(),
        }
    }

    pub fn process(role: impl Into<String>) -> Self {
        Self::Process { role: role.into() }
    }

    pub fn executor(executor_id: impl Into<String>) -> Self {
        Self::Executor {
            executor_id: executor_id.into(),
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::HttpsOrigin { host } => format!("https://{host}"),
            Self::Process { role } => format!("process/{role}"),
            Self::Executor { executor_id } => format!("executor/{executor_id}"),
        }
    }
}
