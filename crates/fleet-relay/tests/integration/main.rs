//! The fleet-relay integration tests as one binary: each extra test binary
//! links the whole crate graph again (docs/agents/rust.md, "Test layout").
//! Only Canopy contracts live here: golden vectors, wire shapes, the
//! handshake and channel refusals (AGENTS.md, "Test policy").

mod codec_vectors;
mod decode_memory;
mod delegation;
mod handshake_vectors;
mod interop;
mod relay;
mod sessions;
