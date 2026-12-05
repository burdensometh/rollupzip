use std::fmt::{Display, Formatter};

/// Errors are deliberately typed because the service protocol must distinguish
/// malformed input, rejected state transitions, corrupt storage, and empty
/// query populations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidConfig(String),
    InvalidInput(String),
    StateConflict(String),
    NotFound(String),
    EmptyPopulation,
    CorruptData(String),
    UnsupportedVersion(u16),
    Overflow(&'static str),
    Interrupted(String),
    Io(String),
    /// A query matched both a materialized partition and one (or more) of its
    /// underlying raw generations without a provable disjoint covering.  The
    /// store refuses to guess because counting either side would double-count
    /// at least one raw generation.
    OverlappingSources(String),
    /// A materialized partition was built against an older catalog revision and
    /// at least one of its leaves has since been superseded.  It remains valid
    /// inside a snapshot taken at its original revision, never at the head.
    StaleMaterialization(String),
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConfig(v) => write!(f, "invalid configuration: {v}"),
            Self::InvalidInput(v) => write!(f, "invalid input: {v}"),
            Self::StateConflict(v) => write!(f, "state conflict: {v}"),
            Self::NotFound(v) => write!(f, "not found: {v}"),
            Self::EmptyPopulation => write!(f, "empty population"),
            Self::CorruptData(v) => write!(f, "corrupt data: {v}"),
            Self::UnsupportedVersion(v) => write!(f, "unsupported version: {v}"),
            Self::Overflow(v) => write!(f, "numeric overflow: {v}"),
            Self::Interrupted(v) => write!(f, "operation interrupted: {v}"),
            Self::Io(v) => write!(f, "I/O error: {v}"),
            Self::OverlappingSources(v) => write!(f, "overlapping sources: {v}"),
            Self::StaleMaterialization(v) => write!(f, "stale materialization: {v}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;
