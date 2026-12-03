//! Serves the fleet MCP tools on stdin/stdout, the way `fleet mcp` will.
//!
//! ```text
//! FLEET_HOME=/tmp/fleet cargo run -p fleet-mcp --example serve_stdio
//! ```
//!
//! The daemon is located like everywhere else (`$FLEET_HOME`, `$FLEETD_BIN`)
//! and started on demand. stdout is the protocol channel, so this program
//! never prints to it.

use fleet_client::Paths;
use fleet_mcp::{McpOptions, serve_stdio};

#[tokio::main]
async fn main() -> fleet_mcp::Result<()> {
    serve_stdio(McpOptions::stdio(Paths::resolve(None))).await
}
