//! The Remote Control host (ARCHITECTURE §10b, "Remote Control: the host").
//!
//! `fleet-remote` is an interface, like `fleet-mcp`: `fleetd` starts it while
//! Remote Control is enabled and Canopy is signed in, and stops it otherwise.
//! It speaks Canopy's direct protocol through `fleet-relay`, asks the daemon's
//! remote-control state for everything it decides through [`HostEnv`], and
//! never depends on `fleet-daemon`.

pub mod env;

pub use env::{HostEnv, Lease, MintedToken, RelayTrust, RevokeFailed};

mod channels;
mod host;
mod mirror;
mod outbound;
mod projection;
mod reader;

pub use host::{HOST_PROTOCOL_VERSION, Host, HostHandle};
#[cfg(feature = "perf")]
pub use outbound::perf;
