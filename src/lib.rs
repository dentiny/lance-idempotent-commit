//! Retry an append to an existing Lance dataset using its original read version.
//!
//! Save the [`AppendToken`] before submitting the first commit. All writers for
//! one logical batch must reuse that token. Lance checks the key during commit,
//! including conflict resolution, so there is no separate check-then-write race.
//! Retain the base version and subsequent history for the entire retry window.

mod append;
mod error;
mod outcome;

pub use append::{APPEND_KEY, AppendToken};
pub use error::Error;
pub use outcome::CommitOutcome;
