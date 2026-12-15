//! Datadog log payloads (`/api/v2/logs`, `/v1/input`) -> canonical logs.

use pandion_core::PandionError;
use pandion_core::schema::{CanonicalBatch, LogRow, logs_batch};
use serde_json::Value;

use crate::common::{
    DatadogLimits, attr_bytes, attrs_from_object, f64_of, parse_tags, push_attr, split_batches,
    str_field,
};

fn row_bytes(row: &LogRow) -> usize {
    64 + row.severity_text.len()
        + row.body_type.len()
        + row.body_value.len()
        + row.service_name.len()
        + row.event_name.len()
        + attr_bytes(&row.resource_attrs)
        + attr_bytes(&row.attrs)
}

fn severity_number(status: &str) -> i32 {
    match status.to_ascii_lowercase().as_str() {
        "trace" | "trace2" | "trace3" | "trace4" => 1,
        "debug" | "debug2" | "debug3" | "debug4" => 5,
        "info" | "informational" | "notice" => 9,
        "warn" | "warning" | "warn2" | "warn3" | "warn4" => 13,
        "error" | "err" => 17,
        "critical" | "crit" | "alert" | "emergency" | "fatal" => 21,
        _ => 0,
    }
}

fn parse_hex_id<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != N * 2 {
        return None;
    }
    let bytes = text.as_bytes();
    let mut out = [0u8; N];
    for index in 0..N {
        let high = (bytes[index * 2] as char).to_digit(16)?;
        let low = (bytes[index * 2 + 1] as char).to_digit(16)?;
        out[index] = ((high << 4) | low) as u8;
    }
    Some(out)
}

fn timestamp_nanos(value: Option<&Value>) -> u64 {
    let ts = f64_of(value);
    if !ts.is_finite() || ts <= 0.0 {
        return 0;
    }
    if ts >= 1e17 {
        ts as u64
    } else if ts >= 1e14 {
        (ts * 1_000.0) as u64
    } else if ts >= 1e11 {
        (ts * 1_000_000.0) as u64
    } else {
        (ts * 1_000_000_000.0) as u64
    }
}

fn parse_record(record: &Value, limits: &DatadogLimits) -> Result<LogRow, PandionError> {
    let mut attrs = Vec::new();
    attrs_from_object(record.get("attributes"), &mut attrs);
    parse_tags(record.get("ddtags"), &mut attrs);
    if let Some(source) = record.get("ddsource").and_then(Value::as_str)
        && !source.is_empty()
    {
        push_attr(
            &mut attrs,
            "datadog.source",
            &Value::String(source.to_owned()),
        );
    }
    let mut resource_attrs = Vec::new();
    let service = str_field(record, "service");
    if !service.is_empty() {
        push_attr(
            &mut resource_attrs,
            "service.name",
            &Value::String(service.clone()),
        );
    }
    let hostname = str_field(record, "hostname");
    if !hostname.is_empty() {
        push_attr(&mut resource_attrs, "host.name", &Value::String(hostname));
    }
    if attrs.len() > limits.max_attributes_per_record
        || resource_attrs.len() > limits.max_attributes_per_record
    {
        return Err(PandionError::limit("datadog.attribute_limit"));
    }
    let status = str_field(record, "status");
    let severity_number = severity_number(&status);
    let message = match record.get("message") {
        Some(Value::String(text)) => text.clone(),
        Some(other) if !other.is_null() => other.to_string(),
        _ => String::new(),
    };
    let time = timestamp_nanos(record.get("timestamp").or_else(|| record.get("time")));
    let trace_id = record
        .get("trace_id")
        .or_else(|| record.get("traceId"))
        .and_then(Value::as_str)
        .and_then(parse_hex_id::<16>);
    let span_id = record
        .get("span_id")
        .or_else(|| record.get("spanId"))
        .and_then(Value::as_str)
        .and_then(parse_hex_id::<8>);
    Ok(LogRow {
        time_unix_nano: time,
        observed_time_unix_nano: time,
        severity_number,
        severity_text: status,
        body_type: "string".to_owned(),
        body_value: message,
        service_name: if service.is_empty() {
            "unknown_service".to_owned()
        } else {
            service
        },
        resource_attrs,
        scope_name: String::new(),
        scope_version: String::new(),
        scope_attrs: Vec::new(),
        attrs,
        trace_id,
        span_id,
        flags: 0,
        event_name: String::new(),
    })
}

pub(crate) fn parse_value(
    root: &Value,
    limits: &DatadogLimits,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    let mut rows = Vec::new();
    match root {
        Value::Array(records) => {
            for record in records {
                rows.push(parse_record(record, limits)?);
            }
        }
        Value::Object(object) => {
            if let Some(Value::Array(records)) = object.get("logs") {
                for record in records {
                    rows.push(parse_record(record, limits)?);
                }
            } else if object.contains_key("message") {
                rows.push(parse_record(root, limits)?);
            } else {
                return Err(PandionError::parse("datadog.logs_shape", 0));
            }
        }
        _ => return Err(PandionError::parse("datadog.logs_shape", 0)),
    }
    split_batches(&rows, limits, row_bytes, logs_batch)
}
