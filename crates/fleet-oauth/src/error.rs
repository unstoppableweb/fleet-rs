use thiserror::Error;

/// OAuth protocol errors that are safe to format or log.
#[derive(Debug, Error)]
pub enum OAuthError {
    /// An input URL or OAuth metadata document was invalid.
    #[error("invalid OAuth URL or metadata")]
    InvalidMetadata,
    /// The URL does not satisfy the configured address policy.
    #[error("OAuth URL was rejected by the address policy")]
    AddressPolicy,
    /// The host did not resolve to an allowed address.
    #[error("OAuth host did not resolve to an allowed address")]
    Dns,
    /// The request exceeded its time limit.
    #[error("OAuth request timed out")]
    Timeout,
    /// The network request failed without exposing request or response data.
    #[error("OAuth network request failed")]
    Network,
    /// The server returned an unsuccessful HTTP status.
    #[error("OAuth server returned HTTP status {status}")]
    HttpStatus { status: u16 },
    /// The server returned a non-JSON response where JSON was expected.
    #[error("OAuth server returned a non-JSON response")]
    ContentType,
    /// The server response exceeded the configured size limit.
    #[error("OAuth response exceeded the size limit")]
    ResponseTooLarge,
    /// An OAuth response could not be parsed.
    #[error("invalid OAuth response")]
    InvalidResponse,
    /// The authorization server metadata issuer differed from the discovered issuer.
    #[error("authorization server issuer did not match")]
    IssuerMismatch,
    /// The authorization server did not advertise PKCE S256 support.
    #[error("authorization server does not support PKCE S256")]
    PkceS256Required,
    /// The advertised resource neither equals the server URL nor covers it
    /// (same scheme, host and port, and a path that is a whole-segment prefix
    /// of the server URL's path), or its path has a query, an empty segment or
    /// a dot segment.
    #[error("the advertised resource does not cover the server URL")]
    ResourceMismatch,
    /// The metadata names a wider resource than the server URL, but it did not
    /// come from that resource's RFC 9728 well-known URL.
    #[error("metadata for a wider resource did not come from its well-known URL")]
    ResourceMetadataLocation,
    /// Advertised scopes are not RFC 6749 scope tokens, have an empty entry,
    /// or exceed 64 scopes or 2 KiB.
    #[error("advertised OAuth scopes are invalid")]
    InvalidScope,
    /// A token grant failed and can be classified by the caller.
    #[error(transparent)]
    Token(#[from] TokenError),
    /// Discovery failed at `step`; `cause` is the value-free reason.
    #[error("{step}: {cause}")]
    Discovery {
        /// The discovery step that failed.
        step: DiscoveryStep,
        /// Why that step failed.
        cause: Box<OAuthError>,
    },
}

impl OAuthError {
    /// The reason without any [`OAuthError::Discovery`] step wrappers.
    #[must_use]
    pub fn root(&self) -> &Self {
        match self {
            Self::Discovery { cause, .. } => cause.root(),
            other => other,
        }
    }

    /// Wraps an error as a failure of discovery `step`, for `map_err`.
    pub fn at(step: DiscoveryStep) -> impl FnOnce(Self) -> Self {
        move |cause| Self::Discovery {
            step,
            cause: Box::new(cause),
        }
    }
}

/// The step of [`discover`](crate::discover) that failed, named in its error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscoveryStep {
    /// The server URL itself (syntax and address policy).
    ServerUrl,
    /// The unauthenticated MCP `initialize` request and its challenge.
    InitializeProbe,
    /// RFC 9728 protected-resource metadata (fetch, parse, `resource`).
    ProtectedResourceMetadata,
    /// RFC 8414 / `OpenID` authorization-server metadata (fetch, issuer, PKCE).
    AuthorizationServerMetadata,
    /// The authorization, token, registration and revocation endpoints.
    Endpoints,
}

impl std::fmt::Display for DiscoveryStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ServerUrl => "server URL",
            Self::InitializeProbe => "initialize probe",
            Self::ProtectedResourceMetadata => "protected resource metadata",
            Self::AuthorizationServerMetadata => "authorization server metadata",
            Self::Endpoints => "OAuth endpoints",
        })
    }
}

/// The terminal OAuth errors that require a new sign-in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalError {
    /// The grant or refresh token is no longer valid.
    InvalidGrant,
    /// The client credentials are invalid.
    InvalidClient,
    /// The client is not allowed to use this grant.
    UnauthorizedClient,
}

impl TerminalError {
    pub(crate) fn from_code(code: &str) -> Option<Self> {
        match code {
            "invalid_grant" => Some(Self::InvalidGrant),
            "invalid_client" => Some(Self::InvalidClient),
            "unauthorized_client" => Some(Self::UnauthorizedClient),
            _ => None,
        }
    }

    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::InvalidGrant => "invalid_grant",
            Self::InvalidClient => "invalid_client",
            Self::UnauthorizedClient => "unauthorized_client",
        }
    }
}

/// Whether a token request failed terminally or may be retried later.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TokenError {
    /// A new authorization grant is required.
    #[error("OAuth grant requires a new sign-in ({0})")]
    Terminal(TerminalError),
    /// The request may succeed if retried later.
    #[error("OAuth token request failed transiently")]
    Transient,
}

impl std::fmt::Display for TerminalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
