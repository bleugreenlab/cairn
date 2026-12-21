use std::io;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub trait GuiIo: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> GuiIo for T {}

pub type BoxedIo = Box<dyn GuiIo>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunnerIdentity {
    pub address: String,
    pub pin: String,
}

#[async_trait]
pub trait GuiDialer: Send + Sync {
    async fn dial(&self, runner: &RunnerIdentity) -> io::Result<BoxedIo>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TailnetTcp;

#[async_trait]
impl GuiDialer for TailnetTcp {
    async fn dial(&self, runner: &RunnerIdentity) -> io::Result<BoxedIo> {
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&runner.address))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connecting to the runner"))??;
        stream.set_nodelay(true)?;
        Ok(Box::new(stream))
    }
}
