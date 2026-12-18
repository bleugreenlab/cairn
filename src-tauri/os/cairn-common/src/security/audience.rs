use serde::Serialize;

/// The one destination a leased credential may be presented to.
///
/// Non-secret by construction: every variant names a place, never a value. The
/// audience is what makes a lease narrower than the credential behind it — a
/// token good for `api.github.com` is refused at every other destination, so a
/// call site that reaches for the wrong lease fails loudly instead of
/// authenticating somewhere it should not.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum LeaseAudience {
    /// An HTTPS host this credential may be sent to. Compared on the host
    /// alone: a bearer is scoped by who can read it, and every path on one host
    /// can.
    HttpsOrigin { host: String },
    /// A named consumer role Cairn hands the credential to — a child process it
    /// launches, or a client inside this process that will present it onward.
    /// Named by role rather than by pid, so the audience survives a restart of
    /// that role.
    Process { role: String },
    /// One enrolled executor, by the name that addresses it.
    Executor { executor_id: String },
}

impl LeaseAudience {
    /// An HTTPS destination. The host is lower-cased so `API.GitHub.com` and
    /// `api.github.com` are one audience rather than two.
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

    /// Human-readable form for refusal messages and the inventory.
    pub fn label(&self) -> String {
        match self {
            Self::HttpsOrigin { host } => format!("https://{host}"),
            Self::Process { role } => format!("process/{role}"),
            Self::Executor { executor_id } => format!("executor/{executor_id}"),
        }
    }
}
