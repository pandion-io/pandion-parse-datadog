//! Shared decoding helpers for Datadog JSON/MsgPack payloads.

use std::borrow::Cow;
use std::io::Read;

use flate2::read::{GzDecoder, ZlibDecoder};
use pandion_core::PandionError;
use pandion_core::schema::{Attr, CanonicalBatch};
use serde_json::Value;

/// Datadog wire encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatadogFormat {
    Json,
    MsgPack,
}

/// HTTP content encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Compression {
    None,
    Gzip,
    Deflate,
}

/// Resource limits applied before/while decoding Datadog payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatadogLimits {
    pub max_input_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_records_per_batch: usize,
    pub max_batch_bytes: usize,
    pub max_attributes_per_record: usize,
}

impl Default for DatadogLimits {
    fn default() -> Self {
        Self {
            max_input_bytes: 32 * 1024 * 1024,
            max_decompressed_bytes: 128 * 1024 * 1024,
            max_records_per_batch: 10_000,
            max_batch_bytes: 4 * 1024 * 1024,
            max_attributes_per_record: 1024,
        }
    }
}

pub(crate) fn decode_payload(
    payload: &[u8],
    format: DatadogFormat,
    compression: Compression,
    limits: &DatadogLimits,
) -> Result<Value, PandionError> {
    if payload.len() > limits.max_input_bytes {
        return Err(PandionError::limit("datadog.input_too_large"));
    }
    let decoded: Cow<'_, [u8]> = match compression {
        Compression::None => Cow::Borrowed(payload),
        Compression::Gzip => {
            let mut out = Vec::new();
            read_bounded(
                GzDecoder::new(payload),
                &mut out,
                limits.max_decompressed_bytes,
            )?;
            Cow::Owned(out)
        }
        Compression::Deflate => {
            let mut out = Vec::new();
            if read_bounded(
                ZlibDecoder::new(payload),
                &mut out,
                limits.max_decompressed_bytes,
            )
            .is_err()
            {
                out.clear();
                read_bounded(
                    flate2::read::DeflateDecoder::new(payload),
                    &mut out,
                    limits.max_decompressed_bytes,
                )?;
            }
            Cow::Owned(out)
        }
    };
    let value = match format {
        DatadogFormat::Json => {
            serde_json::from_slice(&decoded).map_err(|_| PandionError::parse("datadog.json", 0))?
        }
        DatadogFormat::MsgPack => rmp_serde::from_slice(&decoded)
            .map_err(|_| PandionError::parse("datadog.msgpack", 0))?,
    };
    Ok(value)
}

fn read_bounded(reader: impl Read, out: &mut Vec<u8>, max: usize) -> Result<(), PandionError> {
    let mut limited = reader.take(max as u64 + 1);
    limited
        .read_to_end(out)
        .map_err(|_| PandionError::parse("datadog.decompress", 0))?;
    if out.len() > max {
        return Err(PandionError::limit("datadog.decompressed_too_large"));
    }
    Ok(())
}

pub(crate) fn str_field(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

pub(crate) fn u64_of(value: Option<&Value>) -> u64 {
    match value {
        Some(Value::Number(number)) => number
            .as_u64()
            .or_else(|| number.as_i64().map(|v| v as u64))
            .unwrap_or(0),
        Some(Value::String(text)) => parse_flex_u64(text),
        Some(Value::Bool(flag)) => u64::from(*flag),
        _ => 0,
    }
}

fn parse_flex_u64(text: &str) -> u64 {
    let text = text.trim();
    if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        return u64::from_str_radix(hex, 16).unwrap_or(0);
    }
    text.parse::<u64>()
        .or_else(|_| text.parse::<i64>().map(|v| v as u64))
        .or_else(|_| u64::from_str_radix(text, 16))
        .unwrap_or(0)
}

pub(crate) fn f64_of(value: Option<&Value>) -> f64 {
    match value {
        Some(Value::Number(number)) => number.as_f64().unwrap_or(0.0),
        Some(Value::String(text)) => text.parse().unwrap_or(0.0),
        _ => 0.0,
    }
}

pub(crate) fn truthy(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Bool(flag)) => *flag,
        Some(Value::Number(number)) => number.as_i64().unwrap_or(0) != 0,
        Some(Value::String(text)) => !text.is_empty() && text != "0" && text != "false",
        _ => false,
    }
}

pub(crate) fn value_to_text(value: &Value) -> (pandion_core::schema::AttrKind, String) {
    use pandion_core::schema::AttrKind;
    match value {
        Value::String(text) => (AttrKind::String, text.clone()),
        Value::Bool(flag) => (AttrKind::Bool, flag.to_string()),
        Value::Number(number) => {
            if let Some(int) = number.as_i64() {
                (AttrKind::Int, int.to_string())
            } else {
                (AttrKind::Double, number.as_f64().unwrap_or(0.0).to_string())
            }
        }
        Value::Null => (AttrKind::String, String::new()),
        other => (AttrKind::KvList, other.to_string()),
    }
}

pub(crate) fn push_attr(attrs: &mut Vec<Attr>, key: &str, value: &Value) {
    let (kind, text) = value_to_text(value);
    attrs.push(Attr {
        key: key.to_owned(),
        kind,
        value: text,
    });
}

pub(crate) fn push_tag(attrs: &mut Vec<Attr>, tag: &str) {
    use pandion_core::schema::AttrKind;
    let tag = tag.trim();
    if tag.is_empty() {
        return;
    }
    let (key, value) = tag.split_once(':').unwrap_or(("tag", tag));
    attrs.push(Attr {
        key: key.trim().to_owned(),
        kind: AttrKind::String,
        value: value.trim().to_owned(),
    });
}

pub(crate) fn parse_tags(value: Option<&Value>, attrs: &mut Vec<Attr>) {
    match value {
        Some(Value::Array(items)) => {
            for item in items {
                if let Some(tag) = item.as_str() {
                    push_tag(attrs, tag);
                }
            }
        }
        Some(Value::String(text)) => {
            for tag in text.split(',') {
                push_tag(attrs, tag);
            }
        }
        _ => {}
    }
}

pub(crate) fn attrs_from_object(value: Option<&Value>, attrs: &mut Vec<Attr>) {
    if let Some(Value::Object(map)) = value {
        for (key, item) in map {
            push_attr(attrs, key, item);
        }
    }
}

pub(crate) fn service_from_attrs(attrs: &[Attr]) -> String {
    attrs
        .iter()
        .find(|attr| attr.key == "service" || attr.key == "service.name")
        .map_or_else(|| "unknown_service".to_owned(), |attr| attr.value.clone())
}

pub(crate) fn attr_bytes(attrs: &[Attr]) -> usize {
    attrs
        .iter()
        .map(|attr| attr.key.len() + attr.value.len() + 8)
        .sum()
}

pub(crate) fn split_batches<T>(
    rows: &[T],
    limits: &DatadogLimits,
    estimate: impl Fn(&T) -> usize,
    build: impl Fn(&[T]) -> Result<CanonicalBatch, arrow_schema::ArrowError>,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let max_records = limits.max_records_per_batch.max(1);
    let max_bytes = limits.max_batch_bytes.max(1);
    let mut batches = Vec::new();
    let mut start = 0;
    let mut bytes = 0;
    while start < rows.len() {
        let mut end = start;
        while end < rows.len() && end - start < max_records {
            let row_bytes = estimate(&rows[end]);
            if end > start && bytes + row_bytes > max_bytes {
                break;
            }
            bytes += row_bytes;
            end += 1;
        }
        let batch =
            build(&rows[start..end]).map_err(|_| PandionError::internal("datadog.arrow_build"))?;
        batches.push(batch);
        start = end;
        bytes = 0;
    }
    Ok(batches)
}
