//! Test doubles for this crate's tests and the later phases' tests: a stub
//! relay and a Rust test controller. Behind the `testing` feature; never in a
//! release build. Keys here are synthetic.

pub mod controller;
pub mod stub_relay;

std::thread_local! {
    pub static HOLD_UNTIL_DRAIN: tokio::sync::watch::Sender<bool> = tokio::sync::watch::channel(false).0;
}
