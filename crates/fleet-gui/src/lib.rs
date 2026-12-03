//! The fleet desktop app (GPUI).
//!
//! A thin client of `fleetd`: [`bridge`] runs `fleet-client` on a tokio
//! runtime and hands batches of updates to the UI thread; [`model`] is a pure
//! Rust mirror of the daemon's entities with an incrementally maintained
//! flattened row list; [`views`] render it with virtualized lists.
//!
//! # Agents: never open a window
//!
//! `fleet-gui` (the binary) opens an on-screen window. **Agents and CI must not
//! run it** (see `AGENTS.md`). Verify appearance and frame time with the
//! headless harness instead (`--features headless`): [`headless`] drives the
//! same `Workspace` in GPUI's `HeadlessAppContext` and never touches the window
//! server.
//!
//! ```text
//! cargo run --release --features headless --example headless_shots   # PNGs
//! cargo run --release --features headless --example headless_bench   # frame times
//! ```

#![allow(
    missing_debug_implementations,
    reason = "GPUI handles and closures in view structs are not Debug"
)]

pub mod actions;
pub mod app;
pub mod app_icon;
pub mod assets;
pub mod bridge;
pub mod clock;
pub mod config;
pub mod format;
#[cfg(feature = "headless")]
pub mod headless;
#[cfg(feature = "headless")]
pub mod headless_background;
#[cfg(feature = "headless")]
pub mod headless_controls;
#[cfg(feature = "headless")]
pub mod headless_diff_stats;
#[cfg(feature = "headless")]
pub mod headless_idle_page;
#[cfg(feature = "headless")]
pub mod headless_sidebar;
#[cfg(feature = "headless")]
pub mod headless_turn_end;
#[cfg(feature = "headless")]
pub mod headless_usage_banner;
pub mod local_time;
pub mod model;
pub mod open_in;
pub mod opener;
pub mod perf;
pub mod picker;
pub mod prefs;
pub mod state;
pub mod theme;
pub mod transcript;
pub mod ui;
pub mod views;

pub mod window_state;
