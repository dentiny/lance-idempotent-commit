/// Both outcomes identify the winning version, even if newer commits exist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed(u64),
    AlreadyCommitted(u64),
}

impl CommitOutcome {
    pub fn version(self) -> u64 {
        match self {
            Self::Committed(v) | Self::AlreadyCommitted(v) => v,
        }
    }
}
