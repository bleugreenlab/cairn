#[derive(Clone, PartialEq, Eq)]
pub struct StoredToken {
    pub token: String,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TokenKind {
    Account,
    Anonymous,
}

impl TokenKind {
    pub fn field(self) -> &'static str {
        match self {
            Self::Account => "account-token",
            Self::Anonymous => "anonymous-token",
        }
    }
}

// WHY: `Err` means the store cannot answer now and the caller retries; `Ok(None)` means it holds no
// readable token. Only the second may lead to registering or signing in again.
pub trait AccountTokens: Send + Sync {
    fn load(&self, kind: TokenKind, device_id: &str) -> Result<Option<StoredToken>, String>;
    fn save(&self, kind: TokenKind, device_id: &str, token: &StoredToken) -> Result<(), String>;
    fn forget_except(&self, kind: TokenKind, keep: Option<&str>) -> Result<(), String>;
}

pub(super) struct NoTokens;

const NOT_OPENED: &str = "the secret store has not been opened yet";

impl AccountTokens for NoTokens {
    fn load(&self, _kind: TokenKind, _device_id: &str) -> Result<Option<StoredToken>, String> {
        Err(NOT_OPENED.into())
    }

    fn save(&self, _kind: TokenKind, _device_id: &str, _token: &StoredToken) -> Result<(), String> {
        Err(NOT_OPENED.into())
    }

    fn forget_except(&self, _kind: TokenKind, _keep: Option<&str>) -> Result<(), String> {
        Err(NOT_OPENED.into())
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub struct MemoryTokens {
    held: std::sync::Mutex<std::collections::BTreeMap<(TokenKind, String), StoredToken>>,
    unavailable: std::sync::atomic::AtomicBool,
}

#[cfg(any(test, feature = "test-utils"))]
impl MemoryTokens {
    pub fn set_unavailable(&self, unavailable: bool) {
        self.unavailable
            .store(unavailable, std::sync::atomic::Ordering::SeqCst);
    }

    fn check(&self) -> Result<(), String> {
        if self.unavailable.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("locked".into());
        }
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl AccountTokens for MemoryTokens {
    fn load(&self, kind: TokenKind, device_id: &str) -> Result<Option<StoredToken>, String> {
        self.check()?;
        let held = self.held.lock().unwrap();
        Ok(held.get(&(kind, device_id.to_string())).cloned())
    }

    fn save(&self, kind: TokenKind, device_id: &str, token: &StoredToken) -> Result<(), String> {
        self.check()?;
        let mut held = self.held.lock().unwrap();
        held.insert((kind, device_id.to_string()), token.clone());
        Ok(())
    }

    fn forget_except(&self, kind: TokenKind, keep: Option<&str>) -> Result<(), String> {
        self.check()?;
        let mut held = self.held.lock().unwrap();
        held.retain(|(of, device), _| *of != kind || Some(device.as_str()) == keep);
        Ok(())
    }
}
