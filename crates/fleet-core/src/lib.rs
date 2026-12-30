//! Domain types shared by every fleet crate: typed IDs, persistent models,
//! normalized session events, harness capabilities, and endpoint profiles.
//!
//! This crate performs no I/O and depends on no async runtime.

pub mod acp_lifecycle;
pub mod address;
pub mod approval;
pub mod attachment;
pub mod background;
pub mod build_id;
pub mod canopy;
pub mod capabilities;
pub mod change;
pub mod commands;
pub mod endpoint;
pub mod event;
pub mod file_lock;
pub mod file_uri;
pub mod group;
pub mod handoff;
pub mod ids;
pub mod import;
pub mod label;
pub mod limits;
pub mod local_path;
#[cfg(target_os = "macos")]
pub mod macos_acl;
pub mod mcp_servers;
pub mod model;
pub mod order;
pub mod plan;
pub mod plugins;
pub mod private_paths;
pub mod pull_request;
pub mod question;
pub mod remote;
pub mod scheduled;
pub mod session_credential;
pub mod session_labels;
pub mod setting_sources;
pub mod slug;
pub mod source;
pub mod speed;
pub mod store_copy;
pub mod time;
pub mod usage;
pub mod watch;
#[cfg(windows)]
pub mod win_fs;
#[cfg(windows)]
pub mod win_ipc_acl;

pub use canopy::{CanopyAccountChange, CanopyChangeKind, CanopyIdentity};
pub use capabilities::{AccountPlan, Capabilities};
pub use change::Change;
pub use endpoint::EndpointProfile;
pub use event::{EventKind, SessionEvent};
pub use group::{GroupColor, GroupLabel, WorktreeGroup};
pub use ids::{
    CanopySignInId, EndpointId, IdParseError, ItemId, McpSignInId, OperationId, ProjectId,
    RequestId, ReservationId, ScheduledSendId, SessionId, TurnId, WatchBatchId, WatchId,
    WorktreeGroupId, WorktreeId,
};
pub use label::WorktreeLabel;
pub use local_path::check_local_path;
pub use session_credential::SESSION_HOME_ENV;
pub use slug::Slug;
pub use speed::SessionSpeed;
pub use time::Timestamp;
