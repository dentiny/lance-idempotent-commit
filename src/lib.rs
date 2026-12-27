//! Retry an append to an existing Lance dataset using its original read version.
//!
//! Use [`AppendToken::prepare`] or persist the token yourself before staging. All writers for
//! one logical batch must reuse that token. Lance checks the key during commit,
//! including conflict resolution, so there is no separate check-then-write race.
//! Retain the base version and subsequent history for the entire retry window.

mod append;
mod checkpoint;
mod error;
mod outcome;

pub use append::{APPEND_KEY, AppendToken};
pub use checkpoint::PreparedAppend;
pub use error::Error;
pub use outcome::CommitOutcome;
