//! The part of the resource surface the engine itself needs: run-relative
//! addressing, the row grammar and SQL value rendering, the contract-derived
//! affordance blocks, and the values that cross between the engine and the
//! resource readers. Nothing here reads or writes a resource; the readers and
//! writers live above the engine and call down into this module.

pub mod affordance;
pub mod blocking;
pub mod channels;
pub mod executors;
pub mod grants;
pub mod home;
pub mod library_listing;
pub mod node_owner;
pub mod paging;
pub mod payload_keys;
pub mod port;
pub mod posts;
pub mod query;
pub mod sql_policy;
pub mod sql_rows;
pub mod sql_schema;
pub mod sql_values;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
pub mod values;
