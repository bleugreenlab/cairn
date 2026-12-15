//! Placement proposes permutations of existing owner-local positions; the run
//! queue remains the only membership and admission authority.

pub mod projection;

pub mod protection;

pub mod context;
pub mod demand;
pub mod endorsement;
pub mod head_of_line;
pub mod scorer;
pub mod store;

pub mod filing;
pub mod jobs;
pub mod overlap;
pub mod passive;

#[cfg(test)]
mod authority_tests;
#[cfg(test)]
mod cost_fixture;
