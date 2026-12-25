//! The harness service-provider interface shared by every agent adapter.
//!
//! - [`attachments`]: delivering attached files (paths, inline images).
//! - [`spi`]: [`HarnessDriver`] / [`HarnessSession`] traits and [`SessionSpec`].
//! - [`sink`]: the bounded [`EventSink`] adapters report through.
//! - [`tools`]: fleet tools injected into agents.
//! - [`endpoint`]: base-URL routing translated per harness.
//! - [`fake`]: a deterministic harness for tests and benchmarks.

pub mod acp;
pub mod agent_build;
pub mod attachments;
pub mod compaction;
pub mod endpoint;
pub mod fake;
pub mod managed_mcp;
pub mod sink;
pub mod spi;
pub mod tools;

pub use compaction::{CompactionState, CompactionStep};
pub use sink::{EventSink, EventStream, HarnessEvent, ModelChoiceFence, ModelReportOrigin};
pub use spi::{
    AgentInfo, AuthorityEpoch, ChosenSettings, CloseMode, DAEMON_ROUTED_TOOLS, EnvInherit,
    HANDLE_CALL_BUDGET, HarnessDriver, HarnessError, HarnessSession, LaunchCancellation,
    ListChanged, ModeEditId, ModelsSaved, NativeSubagents, PluginSet, ProcessHook, ResumeMode,
    SessionSpec, SettingNow, StartupEffortCheck, TurnModelEvent, TurnModelHook,
};
pub use tools::{
    InjectedTools, McpHttpRoute, McpServerSpec, McpTransport, ToolCallCtx, ToolDef, ToolHost,
    ToolHostResolver, ToolOutput, redact_url,
};
