//! Stewarding a pull request a fork project contributes to its upstream
//! repository (cairn/9036): the PR's identity read from GitHub, the record
//! of it (`cairn_db::storage::upstream_contributions`), and the rules every
//! step shares. Filing names the PR (`execution.contribution`), the
//! `upstream_contribution` operator request's `adopt` act starts the round's
//! branch at the fork tip, and its `update` act fast-forwards the PR's head
//! branch on origin. Nothing here writes toward upstream: the only writes go
//! to origin, and the only upstream calls are reads of one PR.

pub mod filing;
pub(crate) mod github;
pub mod refresh;
