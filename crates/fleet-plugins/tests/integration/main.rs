//! The fleet-plugins integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").

mod effective;
mod golden;
mod projection;
mod store;

use fleet_test_tempdir as test_tempdir;
