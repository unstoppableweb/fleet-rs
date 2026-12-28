//! The fleetd kernel: services, dispatch, event bus, sessions, delegation
//! broker, and the client-facing server.
//!
//! - [`kernel`]: owns services; dispatches requests.
//! - [`server`]: UDS listener, handshake/auth, connections, subscriptions.
//! - [`bus`]: journaled event bus.
//! - [`projects`], [`worktrees`], [`sessions`]: the services.
//! - [`broker`]: the delegation broker and the fleet tool family.
//! - [`attachments`]: files attached to messages.

#![cfg_attr(
    windows,
    expect(
        unsafe_code,
        reason = "Windows named-pipe DACL, peer SID verification, job check, and atomic file replace require Win32 FFI"
    )
)]

pub mod attachments;
pub mod blobs;
pub mod broker;
pub mod bus;
pub mod canopy;
pub mod catalog_events;
pub mod config;
pub mod credentials;
pub mod ctx;
mod daily_copy;
pub mod endpoints;
pub mod error;
#[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Extension dispatch is not connected yet")
)]
mod ext_scope;
#[cfg(all(feature = "ext-host", any(target_os = "linux", target_os = "macos")))]
pub mod ext_worker;
pub mod github;
pub mod import;
pub mod kernel;
pub mod limits;
pub mod mcp_servers;
mod model_catalog;
pub mod on_restart;
pub mod paging;
pub mod plugins;
pub mod policy;
pub mod projects;
pub mod reach;
pub mod scheduled;
pub mod secrets;
pub mod server;
pub mod sessions;
pub mod setting_sources;
#[cfg(test)]
pub(crate) mod test_gate;
#[cfg(feature = "test-support")]
pub mod test_support;
pub mod usage_resume;
pub mod watch_source;
#[cfg(windows)]
pub mod win_fs;
pub mod worktrees;

pub use config::{DaemonConfig, Paths};
pub use error::{ServiceError, ServiceResult};
pub use kernel::{Deps, DriverRegistry, Kernel};

#[cfg(test)]
use ::tempfile as test_tempdir;
