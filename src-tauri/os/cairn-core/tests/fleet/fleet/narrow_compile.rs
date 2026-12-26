pub(crate) mod tests;

use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};
use cairn_core::config::project_settings::NarrowMemoryClass;
use cairn_core::execution::inputs::TreeSnapshot;
pub(crate) use cairn_core::internal::fleet::narrow_compile::*;
use cairn_fleet::check_declaration::CompileClosure;
