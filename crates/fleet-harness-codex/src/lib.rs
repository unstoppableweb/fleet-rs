//! Codex harness over `codex app-server` JSON-RPC.
//!
//! One pooled `codex app-server` process hosts many threads; each fleet
//! session is a Codex thread. Layers, bottom to top:
//!
//! - [`framing`]: byte-level LF line splitting with a hard length bound.
//! - [`protocol`]: hand-written serde types for the used protocol subset.
//! - [`connection`]: id-correlated requests, per-thread routing, backpressure.
//! - [`process`], [`pool`]: spawning and sharing app-server processes.
//! - [`mapping`], `normalize`, `engine`, [`session`]: permission/decision
//!   vocabulary, event normalization, and the session actor.
//! - [`driver`]: [`CodexDriver`], the `HarnessDriver` implementation.

//!
//! # Verified against codex-cli 0.164.0
//!
//! - **Thread-scoped config carries endpoint routing, MCP servers and feature
//!   flags.** The free-form `config` of `thread/start|resume|fork` accepts
//!   `model_provider`, `model_providers.<id>.*` (including `http_headers`),
//!   `mcp_servers.<name>` and `features.*`; a mock server received the
//!   thread's own base URL, bearer and affinity headers. So endpoint routing
//!   does not split the process pool ([`EndpointScope::Thread`], the default).
//!   Codex does not persist thread config: it is resent on every resume.
//!   Its saved provider is overridden explicitly with `modelProvider`; native
//!   resumes resolve it from `config/read`. Parking archives the thread so
//!   resume cannot reuse a loaded thread and ignore fresh route credentials;
//!   if archive fails or is slow, the thread is quarantined and its process
//!   drains (other threads keep running), and an open of the thread waits
//!   until the old process confirms the archive or stops. The driver
//!   unarchives on resume when needed.
//! - **Dynamic tools** (`dynamicTools` on `thread/start`, served over
//!   `item/tool/call`) are experimental API: `initialize` must send
//!   `experimentalApi: true`. `thread/resume` and `thread/fork` cannot add
//!   them, so those fall back to the HTTP MCP route. Codex does keep offering a
//!   resumed thread the ones it was started with, so the session always attaches
//!   the tool host and serves calls for current fleet tool names (the thread's
//!   `NativeRef.extra` records them under `dynamic_tools`).
//! - **Ambient MCP servers start per thread** (user config, plugins, apps).
//!   Fleet threads disable them (`features.plugins=false`, `features.apps=false`,
//!   and `mcp_servers.<name>.enabled=false` for each server `config/read`
//!   reports), see [`CodexConfig::disable_ambient_mcp`].
//! - **Plugin roots** (`selectedCapabilityRoots` on `thread/start`, experimental
//!   API) load a plugin's skills (and its declared MCP servers) in that thread
//!   only, and only with `features.plugins=true`. So a thread with a plugin
//!   selection turns the feature on, and **the user's own `~/.codex` plugins
//!   (skills and MCP servers) then load in that thread too**: Codex has no
//!   switch for "selected roots only". Ambient *config* MCP servers stay
//!   disabled. A thread keeps its roots across `thread/resume` (a resumed
//!   thread in another app-server process still has them), but `thread/resume`
//!   and `thread/fork` cannot change them, and a native fork inherits the
//!   source's. The skills of a root are listed to the model through the
//!   thread's skill tool, not in the `<skills_instructions>` prefix.
//! - **Changing a thread's plugins** is a *capability transition*
//!   (`transition`): `SessionSpec::plugin_fingerprint` is recorded in
//!   `NativeRef.extra` (`{"plugins": "<fingerprint>"}`) when a thread starts;
//!   resuming with a different fingerprint starts a new thread with the new
//!   roots, replays the old conversation into it with `thread/inject_items`
//!   (read from the old rollout, read-only; the context prefix, reasoning,
//!   tool lists and stale skill listings are left out), reports the new thread
//!   as the session's native ref and leaves the old thread untouched and
//!   resumable.
//!   Fleet tools are available again on the new thread (it is a start, not a
//!   resume). `thread/read` only works on loaded threads, hence the rollout is
//!   located by thread id under `CODEX_HOME`.
//! - **Turn-level overrides**: `turn/start` accepts `model` and `effort`
//!   ("this turn and subsequent turns"); `set_model` and
//!   `SessionSpec::reasoning_effort` ride on them.
//! - `thread/unsubscribe` keeps a thread resumable; `thread/archive` makes
//!   `thread/resume` fail with "is archived" until `thread/unarchive`, which
//!   the driver does transparently.
//!
//! # Contracts worth knowing
//!
//! - **Handle methods enqueue and return** (see [`session`]): protocol round
//!   trips run in the session actor, failures surface as events.
//! - **Process environment**: `SessionSpec::env_inherit` selects an
//!   [`process::EnvScope`] that is part of the pooled process's identity;
//!   the default (`Minimal`) is `fleet-proc`'s safe allowlist plus proxy/CA
//!   variables, `XDG_*` and the `OPENAI_*` / `CODEX_*` prefixes.
//! - **Native subagent threads are not ingested.** Codex exposes the relation
//!   (`collabAgentToolCall.receiverThreadIds`, `Thread.parentThreadId`), but
//!   the connection routes frames strictly by thread id: frames of a thread
//!   this adapter did not open are dropped and their server requests answered
//!   fail-closed. So no item is ever emitted for a sub-thread and
//!   `Item::parent` stays `None`; setting it needs route aliasing for the
//!   child threads (frames delivered to the parent's inbox, tagged with their
//!   thread) and a decision about surfacing the children's approvals.

pub(crate) mod catalog;
pub mod connection;
pub mod driver;
pub(crate) mod engine;
pub mod error;
pub mod framing;
pub mod mapping;
pub(crate) mod normalize;
pub mod plan_mode;
pub mod pool;
pub mod process;
pub mod protocol;
pub mod rate_limits;
pub mod session;
pub(crate) mod skills;
pub(crate) mod transition;

pub use driver::{CodexConfig, CodexDriver, EarlierProcess, EndpointScope, ToolInjection};
pub use error::CodexError;
pub use mapping::{ModePolicies, ModePolicy};
pub use process::APP_SERVER_LABEL;
pub use session::CodexSession;
