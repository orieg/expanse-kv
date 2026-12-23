//! `expanse-kv` async TCP server, RESP2/RESP3 command router, persistence
//! wiring, and Prometheus metrics (`docs/PRD.md` §7 Phase 3).

#![forbid(unsafe_code)]

pub mod batch_telemetry;
pub mod config;
pub mod cursor;
pub mod metrics;
pub mod persist_jobs;
pub mod router;
pub mod server;
pub mod tls;
