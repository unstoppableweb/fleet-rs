//! Checks restored startup geometry without a native window.
fn main() -> anyhow::Result<()> {
    fleet_gui::window_state::run_headless_check()
}
