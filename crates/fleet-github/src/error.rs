use fleet_core::Timestamp;

/// Typed failures contain no response body, request headers or credentials.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GithubError {
    #[error("GitHub pull request head changed")]
    HeadChanged,
    #[error("GitHub rate limited until {retry_at:?} (secondary: {secondary})")]
    RateLimited {
        retry_at: Timestamp,
        secondary: bool,
    },
    #[error("GitHub authentication unavailable or rejected")]
    NotAuthenticated,
    #[error("GitHub permission denied")]
    PermissionDenied,
    #[error("GitHub resource not found")]
    NotFound,
    #[error("GitHub request timed out")]
    Timeout,
    #[error("GitHub network error: {0}")]
    Network(String),
    #[error("GitHub server status {0}")]
    Server(u16),
    #[error("Invalid GitHub response: {0}")]
    InvalidResponse(String),
}
impl GithubError {
    pub fn retry_at(&self, now: Timestamp) -> Option<Timestamp> {
        match self {
            Self::RateLimited { retry_at, .. } => Some(*retry_at),
            Self::Timeout | Self::Network(_) | Self::Server(_) => {
                Some(Timestamp(now.0.saturating_add(1000)))
            }
            _ => None,
        }
    }
    pub const fn is_retriable(&self) -> bool {
        matches!(
            self,
            Self::RateLimited { .. } | Self::Timeout | Self::Network(_) | Self::Server(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_policy_preserves_server_deadlines() {
        let deadline = Timestamp(123_000);
        let error = GithubError::RateLimited {
            retry_at: deadline,
            secondary: true,
        };
        assert_eq!(error.retry_at(Timestamp(0)), Some(deadline));
        assert!(error.is_retriable());
        for error in [
            GithubError::NotAuthenticated,
            GithubError::PermissionDenied,
            GithubError::NotFound,
            GithubError::InvalidResponse("malformed".into()),
        ] {
            assert!(!error.is_retriable());
            assert_eq!(error.retry_at(Timestamp(0)), None);
        }
        for error in [
            GithubError::Timeout,
            GithubError::Network("unreachable".into()),
            GithubError::Server(503),
        ] {
            assert!(error.is_retriable());
            assert_eq!(error.retry_at(Timestamp(500)), Some(Timestamp(1500)));
        }
    }
}
