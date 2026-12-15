//! Pure Datadog HTTP telemetry parser: payload bytes -> canonical Arrow batches.
//!
//! Supports Datadog trace, metric, and log intake shapes over JSON or MsgPack
//! with optional gzip/deflate compression. No network, runtime, auth, or
//! storage access.

#![forbid(unsafe_code)]

mod common;
mod logs;
mod metrics;
mod traces;

#[cfg(test)]
mod tests;

use pandion_core::{CanonicalBatch, PandionError};

pub use common::{Compression, DatadogFormat, DatadogLimits};

/// Parse Datadog trace intake payloads (`/v0.4/traces`, `/v0.3/traces`).
pub fn parse_traces(
    payload: &[u8],
    format: DatadogFormat,
    compression: Compression,
    limits: &DatadogLimits,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    let value = common::decode_payload(payload, format, compression, limits)?;
    traces::parse_value(&value, limits)
}

/// Parse Datadog metric intake payloads (`/api/v2/series`, `/api/v1/series`,
/// distribution points / sketches).
pub fn parse_metrics(
    payload: &[u8],
    format: DatadogFormat,
    compression: Compression,
    limits: &DatadogLimits,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    let value = common::decode_payload(payload, format, compression, limits)?;
    metrics::parse_value(&value, limits)
}

/// Parse Datadog log intake payloads (`/api/v2/logs`, `/v1/input`).
pub fn parse_logs(
    payload: &[u8],
    format: DatadogFormat,
    compression: Compression,
    limits: &DatadogLimits,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    let value = common::decode_payload(payload, format, compression, limits)?;
    logs::parse_value(&value, limits)
}
