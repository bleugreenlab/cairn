use std::process::Output;
use std::sync::Arc;
use std::time::Duration;

use cairn_common::identity::PrincipalRef;
use cairn_models::accounts::ProviderAccount;
use cairn_models::subscription::{SignInError, SignInStart, SignInTarget};
use tokio::sync::{mpsc, watch, Mutex, OwnedRwLockReadGuard};

use super::super::account_events::SignInInitiator;
use super::super::Orchestrator;
use crate::backends::agy;
use crate::credentials::{ProviderMetadata, SecretRef};

pub const KEYCHAIN_UNUSABLE: &str = agy::KEYCHAIN_UNUSABLE;
pub const OLD_LOGIN_KEPT: &str = super::OLD_LOGIN_KEPT;
pub const LINK_IN_REPLY: Duration = super::LINK_IN_REPLY;

pub enum IsolatedOperation {
    Status,
    Logout,
    Usage,
}

pub enum IsolatedFailure {
    KeychainUnusable,
    Failed(String),
}

impl From<String> for IsolatedFailure {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<&str> for IsolatedFailure {
    fn from(message: &str) -> Self {
        Self::Failed(message.to_string())
    }
}

impl From<IsolatedFailure> for agy::IsolatedFailure {
    fn from(failure: IsolatedFailure) -> Self {
        match failure {
            IsolatedFailure::KeychainUnusable => Self::KeychainUnusable,
            IsolatedFailure::Failed(message) => Self::Failed(message),
        }
    }
}

pub enum LoginError {
    CodeRefused,
    Failed(String),
}

impl From<String> for LoginError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<LoginError> for agy::LoginError {
    fn from(error: LoginError) -> Self {
        match error {
            LoginError::CodeRefused => Self::CodeRefused,
            LoginError::Failed(message) => Self::Failed(message),
        }
    }
}

pub struct SignInPrompt<'a> {
    pub link: &'a watch::Sender<Option<String>>,
    pub code: &'a Mutex<mpsc::Receiver<String>>,
}

#[async_trait::async_trait]
pub trait StandInCli: Send + Sync {
    fn qualify(&self) -> Result<(), String>;
    fn asks_for_code(&self) -> bool;
    fn has_home(&self, id: &str) -> bool;
    async fn login(
        &self,
        orch: &Orchestrator,
        id: &str,
        prompt: SignInPrompt<'_>,
    ) -> Result<Output, LoginError>;
    async fn initialize(&self, id: &str, writer: PrincipalRef) -> Result<(), String>;
    async fn run(
        &self,
        orch: &Orchestrator,
        id: &str,
        op: IsolatedOperation,
    ) -> Result<Output, IsolatedFailure>;
    async fn adopt(&self, id: &str) -> Result<(), IsolatedFailure>;
    async fn renew(&self, id: &str, writer: PrincipalRef, unusable: bool) -> Result<(), String>;
    async fn purge(&self, id: &str) -> Result<(), String>;
}

struct StandIn(Arc<dyn StandInCli>);

#[async_trait::async_trait]
impl super::ProfileCli for StandIn {
    fn qualify(&self) -> Result<(), String> {
        self.0.qualify()
    }

    fn asks_for_code(&self) -> bool {
        self.0.asks_for_code()
    }

    fn has_home(&self, id: &str) -> bool {
        self.0.has_home(id)
    }

    async fn login(
        &self,
        orch: &Orchestrator,
        id: &str,
        prompt: &agy::SignInPrompt,
    ) -> Result<Output, agy::LoginError> {
        let prompt = SignInPrompt {
            link: &prompt.link,
            code: &prompt.code,
        };
        Ok(self.0.login(orch, id, prompt).await?)
    }

    async fn initialize(&self, id: &str, writer: PrincipalRef) -> Result<(), String> {
        self.0.initialize(id, writer).await
    }

    async fn run(
        &self,
        orch: &Orchestrator,
        id: &str,
        op: agy::IsolatedOperation,
    ) -> Result<Output, agy::IsolatedFailure> {
        let op = match op {
            agy::IsolatedOperation::Status => IsolatedOperation::Status,
            agy::IsolatedOperation::Logout => IsolatedOperation::Logout,
            agy::IsolatedOperation::Usage => IsolatedOperation::Usage,
        };
        Ok(self.0.run(orch, id, op).await?)
    }

    async fn adopt(&self, id: &str) -> Result<(), agy::IsolatedFailure> {
        Ok(self.0.adopt(id).await?)
    }

    async fn renew(&self, id: &str, writer: PrincipalRef, unusable: bool) -> Result<(), String> {
        self.0.renew(id, writer, unusable).await
    }

    async fn purge(&self, id: &str) -> Result<(), String> {
        self.0.purge(id).await
    }
}

pub async fn start_agy_sign_in_with(
    orch: &Orchestrator,
    cli: Arc<dyn StandInCli>,
    sign_in_ref: String,
    target: SignInTarget,
    project_id: Option<String>,
    initiator: SignInInitiator,
) -> Result<SignInStart, SignInError> {
    orch.start_agy_sign_in_with(
        Arc::new(StandIn(cli)),
        sign_in_ref,
        target,
        project_id,
        initiator,
    )
    .await
}

pub async fn recover_agy_profiles_with(
    orch: &Orchestrator,
    cli: Arc<dyn StandInCli>,
) -> Result<(), String> {
    orch.recover_agy_profiles_with(&StandIn(cli)).await
}

pub async fn remove_agy_profile(
    orch: &Orchestrator,
    cli: Arc<dyn StandInCli>,
    id: &str,
) -> Result<(), String> {
    orch.remove_agy_profile(&StandIn(cli), id).await
}

pub async fn journal_agy_removal(orch: &Orchestrator, id: &str) -> Result<String, String> {
    orch.journal_agy_removal(id).await
}

pub fn hold_agy_profile_with_unusable_keychain(orch: &Orchestrator, id: &str) {
    orch.hold_agy_profile_with_unusable_keychain(id);
}

pub fn acquire_agy_profile(
    orch: &Orchestrator,
    id: &str,
) -> Result<OwnedRwLockReadGuard<()>, String> {
    orch.acquire_agy_profile(id)
}

pub fn agy_account(orch: &Orchestrator, id: &str) -> Option<ProviderAccount<SecretRef>> {
    orch.agy_account(id)
}

pub fn edit_agy_store<T>(
    orch: &Orchestrator,
    edit: impl FnOnce(&mut ProviderMetadata) -> Result<T, String>,
) -> Result<T, String> {
    orch.edit_agy_store(edit)
}

pub async fn agy_phase(orch: &Orchestrator, id: &str) -> Result<Option<String>, String> {
    orch.agy_phase(id).await
}

pub async fn set_agy_phase(
    orch: &Orchestrator,
    id: &str,
    reference: Option<&str>,
    phase: &str,
) -> Result<(), String> {
    orch.set_agy_phase(id, reference, phase).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandAccount {
    Shared,
    Separate,
    Unknown,
}

pub struct CommandHost<'a> {
    pub colocated: bool,
    pub machine: Option<&'a str>,
    pub account: Option<u32>,
}

pub fn judge_command_account<'a>(
    hosts: impl Iterator<Item = CommandHost<'a>>,
    this_machine: &str,
    own_account: Option<u32>,
) -> CommandAccount {
    let hosts = hosts.map(|host| super::CommandHost {
        colocated: host.colocated,
        machine: host.machine,
        account: host.account,
    });
    match super::judge_command_account(hosts, this_machine, own_account) {
        super::CommandAccount::Shared => CommandAccount::Shared,
        super::CommandAccount::Separate => CommandAccount::Separate,
        super::CommandAccount::Unknown => CommandAccount::Unknown,
    }
}
