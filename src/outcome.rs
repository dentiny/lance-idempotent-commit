/// Both outcomes identify the winning version, even if newer commits exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed(u64),
    AlreadyCommitted(u64),
}

impl CommitOutcome {
    /// Rows published by this attempt, excluding both early and concurrent replays.
    pub fn rows_committed(self, staged_rows: u64) -> u64 {
        match self {
            Self::Committed(_) => staged_rows,
            Self::AlreadyCommitted(_) => 0,
        }
    }

    pub fn version(self) -> u64 {
        match self {
            Self::Committed(v) | Self::AlreadyCommitted(v) => v,
        }
    }
}
