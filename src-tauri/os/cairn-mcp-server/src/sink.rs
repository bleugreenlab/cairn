use std::future::Future;
use std::pin::Pin;

use cairn_common::protocol::CallbackRequest;

use crate::output::CallbackOutcome;

// WHY: the same type as cairn_platform::stack::BoxFuture, which this crate cannot depend on;
// boxing instead of #[async_trait] keeps implementors' compile cost down.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait CallbackSink: Send + Sync + 'static {
    fn call<'a>(&'a self, request: &'a CallbackRequest) -> BoxFuture<'a, CallbackOutcome>;

    fn describe(&self) -> &str;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestCaller {
    Run { run_id: String },
    ApiClient(Box<cairn_common::protocol::ApiClientOrigin>),
}
