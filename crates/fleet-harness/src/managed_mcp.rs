#![expect(missing_debug_implementations, reason = "No raw MCP frames")]

use compact_str::CompactString;
pub use fleet_core::mcp_servers::MAX_MANAGED_MCP_LINE;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

pub const MANAGED_STDIO_UNAVAILABLE: &str = "The managed stdio MCP server is unavailable.";

pub struct ManagedMcpRequest {
    pub message: Value,
    pub reply: oneshot::Sender<Value>,
    pub cancel: CancellationToken,
}

pub type ManagedMcpNotification = (CompactString, Value);

pub struct ManagedMcp {
    pub servers: Vec<(CompactString, mpsc::Sender<ManagedMcpRequest>)>,
    pub notifications: Mutex<Option<mpsc::Receiver<ManagedMcpNotification>>>,
    pub cancel: CancellationToken,
}
