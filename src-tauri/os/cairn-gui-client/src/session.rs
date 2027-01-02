use std::sync::Arc;

use cairn_common::remote_gui::DeviceStatus;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::approval::{Approvals, Approver};
use crate::bridge::{Bridge, Config, Dead, Device, LinkReport, LinkState, Upstream, CODE_TTL};
use crate::browser::{BrowserHost, BrowserLink};
use crate::{
    ActiveBundle, BundleCache, DeviceStore, Error, GuiClient, KeyLoader, LocalCommands,
    RunnerIdentity, TailnetTcp,
};

pub struct Endpoint {
    pub runner: RunnerIdentity,
    pub display_name: String,
    pub staged_bundle: Option<String>,
    pub approver: Option<Arc<dyn Approver>>,
    pub local: Option<Arc<dyn LocalCommands>>,
    pub browser: Option<Arc<dyn BrowserHost>>,
}

pub struct BridgeSession {
    client: Option<Arc<GuiClient>>,
    cache: BundleCache,
    bridge: Bridge,
    approvals: Option<Arc<Approvals>>,
    maintenance: Mutex<()>,
    server: JoinHandle<std::io::Result<()>>,
    _browser: Option<BrowserLink>,
}

async fn maintain(
    client: &GuiClient,
    cache: &BundleCache,
) -> Result<(ActiveBundle, Option<DeviceStatus>), Error> {
    if let Err(error) = client.rotate().await {
        if LinkReport::from(&error).state == LinkState::Revoked {
            return Err(error);
        }
    }
    let status = client.status().await.ok();
    let bundle = cache.sync(client).await?.bundle().clone();
    Ok((bundle, status))
}

impl BridgeSession {
    pub async fn start(
        endpoint: Endpoint,
        store: DeviceStore,
        cache: BundleCache,
        keys: &dyn KeyLoader,
        preferred_port: Option<u16>,
    ) -> Result<Self, Error> {
        let enrolled = store.load()?.ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "this device is not enrolled",
            ))
        })?;
        if cache.current().ok().flatten().is_none() {
            if let Some(staged) = &endpoint.staged_bundle {
                let _ = cache.adopt(staged).await;
            }
        }
        let opened = GuiClient::open(Arc::new(TailnetTcp), endpoint.runner, store, keys).await;
        let (client, outcome) = match opened {
            Ok(client) => {
                let outcome = maintain(&client, &cache).await;
                (Some(Arc::new(client)), outcome)
            }
            Err(error @ (Error::DeviceKeyChanged | Error::Key(_))) => (None, Err(error)),
            Err(error) => return Err(error),
        };
        let (bundle, status, link) = match outcome {
            Ok((bundle, status)) => (bundle, status, LinkReport::connected()),
            Err(error) => {
                let link = LinkReport::from(&error);
                match cache.current().ok().flatten() {
                    Some(bundle) => (bundle, None, link),
                    None => return Err(error),
                }
            }
        };
        let upstream: Arc<dyn Upstream> = match &client {
            Some(client) => client.clone(),
            None => Arc::new(Dead),
        };
        let approvals = endpoint.approver.map(|approver| {
            Arc::new(Approvals::new(
                upstream.clone(),
                approver,
                enrolled.enrollment_id.clone(),
            ))
        });
        let (bridge, listener) = Bridge::bind(Config {
            upstream,
            approvals: approvals.clone(),
            local: endpoint.local,
            device: Device {
                display_name: endpoint.display_name,
                enrollment_id: enrolled.enrollment_id,
                key_backing: enrolled.key_backing.as_str().to_owned(),
            },
            bundle: Some(bundle),
            link,
            status,
            code_ttl: CODE_TTL,
            preferred_port,
        })
        .await?;
        let server = cairn_common::task::spawn(bridge.clone().serve(listener));
        let browser = client
            .clone()
            .zip(endpoint.browser)
            .map(|(client, host)| BrowserLink::start(client, host));
        Ok(Self {
            _browser: browser,
            client,
            cache,
            bridge,
            approvals,
            maintenance: Mutex::new(()),
            server,
        })
    }

    pub fn bridge(&self) -> &Bridge {
        &self.bridge
    }

    pub fn approvals(&self) -> Option<&Arc<Approvals>> {
        self.approvals.as_ref()
    }

    pub fn client(&self) -> Option<&Arc<GuiClient>> {
        self.client.as_ref()
    }

    pub async fn refresh(&self) {
        let Some(client) = &self.client else {
            return;
        };
        let _guard = self.maintenance.lock().await;
        match maintain(client, &self.cache).await {
            Ok((bundle, status)) => {
                self.bridge.set_bundle(bundle);
                if let Some(status) = status {
                    self.bridge.set_status(status);
                }
                self.bridge.connected();
            }
            Err(error) => self.bridge.note(&error),
        }
    }

    pub async fn release(&self) -> Result<(), Error> {
        match &self.client {
            Some(client) => client.release().await,
            None => Err(Error::DeviceKeyChanged),
        }
    }

    pub async fn stopped(&mut self) -> Result<(), String> {
        match (&mut self.server).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(error) => Err(error.to_string()),
        }
    }
}

impl Drop for BridgeSession {
    fn drop(&mut self) {
        self.server.abort();
    }
}
