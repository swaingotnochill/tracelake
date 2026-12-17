//! Chaos test harness for TraceLake.
//!
//! The harness runs a real server process, feeds it spans over HTTP (JSON
//! and OTLP), compacts, deletes, and expires, kills the server with
//! `kill -9` at seeded moments or at named crash points, restarts it on the
//! same data directory, and checks after every restart that nothing the
//! server acknowledged was lost, duplicated, or brought back. See
//! `docs/chaos.md`.

pub mod check;
pub mod cli;
pub mod client;
pub mod compactors;
pub mod exec;
pub mod manifest;
pub mod model;
pub mod orphans;
pub mod otlp;
pub mod plan;
pub mod plant;
pub mod report;
pub mod rng;
pub mod runner;
pub mod scratch;
pub mod selftest;
pub mod server;
pub mod spans;
