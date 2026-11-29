//! Protocol errors for authenticated space responses.
//!
//! Each variant carries the XRPC error name it is reported as.
//!
//! Reference: upstream `packages/space/src/error.ts`.

/// A failure to establish a MAC secret or to authenticate a response.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpaceError {
    /// A response MAC, or the request for one, is missing or invalid.
    #[error("{0}")]
    InvalidSpaceMac(String),
    /// A KEM key or key share is malformed or not P-256.
    #[error("{0}")]
    InvalidKemKey(String),
    /// Authenticated repo data is not the repo data that was requested.
    #[error("{0}")]
    InvalidSpaceRepo(String),
}

impl SpaceError {
    pub fn mac(message: impl Into<String>) -> Self {
        Self::InvalidSpaceMac(message.into())
    }

    pub fn kem(message: impl Into<String>) -> Self {
        Self::InvalidKemKey(message.into())
    }

    pub fn repo(message: impl Into<String>) -> Self {
        Self::InvalidSpaceRepo(message.into())
    }

    /// The XRPC error name.
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidSpaceMac(_) => "InvalidSpaceMac",
            Self::InvalidKemKey(_) => "InvalidKemKey",
            Self::InvalidSpaceRepo(_) => "InvalidSpaceRepo",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::InvalidSpaceMac(m) | Self::InvalidKemKey(m) | Self::InvalidSpaceRepo(m) => m,
        }
    }
}
