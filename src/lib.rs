//! Pure Datadog parser: bytes -> canonical `pandion-core` Arrow batches.
//!
//! Boundaries (see `docs/PARSING.md`):
//! - No networking, runtime (`await`), auth, storage, or configuration.
//! - Accepts bounded raw payload bytes/chunks supplied by `pandion-ingest`.
//! - Datadog wire/JSON types stay inside this crate; only canonical batches leave.
//!
//! Planned dependencies (not yet wired): `pandion-core`, `serde`/`simd-json`, `arrow-*`.
