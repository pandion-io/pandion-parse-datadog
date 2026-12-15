//! Datadog trace payload (`/v0.4/traces`, `/v0.3/traces`) -> canonical traces.

use pandion_core::PandionError;
use pandion_core::schema::{Attr, AttrKind, CanonicalBatch, TraceRow, traces_batch};
use serde_json::Value;

use crate::common::{
    DatadogLimits, attr_bytes, attrs_from_object, f64_of, parse_tags, push_attr, push_tag,
    split_batches, str_field, truthy, u64_of,
};

fn id16(id: u64) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[8..].copy_from_slice(&id.to_be_bytes());
    out
}

fn id8(id: u64) -> [u8; 8] {
    id.to_be_bytes()
}

fn row_bytes(row: &TraceRow) -> usize {
    64 + row.name.len()
        + row.service_name.len()
        + row
            .resource_attrs
            .iter()
            .map(|a| a.key.len() + a.value.len() + 8)
            .sum::<usize>()
        + attr_bytes(&row.attrs)
        + attr_bytes(&row.scope_attrs)
}

struct RowInput<'a> {
    name: String,
    resource: &'a str,
    service: &'a str,
    start: u64,
    duration: u64,
    error: bool,
    attrs: Vec<Attr>,
}

fn build_row(
    trace_id: u64,
    span_id: u64,
    parent_id: u64,
    input: RowInput<'_>,
    limits: &DatadogLimits,
) -> Result<TraceRow, PandionError> {
    if input.attrs.len() > limits.max_attributes_per_record {
        return Err(PandionError::limit("datadog.attribute_limit"));
    }
    let mut resource_attrs = Vec::new();
    if !input.service.is_empty() {
        push_attr(
            &mut resource_attrs,
            "service.name",
            &Value::String(input.service.to_owned()),
        );
    }
    if !input.resource.is_empty() {
        push_attr(
            &mut resource_attrs,
            "resource",
            &Value::String(input.resource.to_owned()),
        );
    }
    Ok(TraceRow {
        trace_id: id16(trace_id),
        span_id: id8(span_id),
        parent_span_id: if parent_id == 0 {
            None
        } else {
            Some(id8(parent_id))
        },
        trace_state: String::new(),
        name: input.name,
        kind: 0,
        start_time_unix_nano: input.start,
        end_time_unix_nano: input.start.saturating_add(input.duration),
        status_code: if input.error { 2 } else { 0 },
        status_message: String::new(),
        service_name: if input.service.is_empty() {
            "unknown_service".to_owned()
        } else {
            input.service.to_owned()
        },
        resource_attrs,
        scope_name: String::new(),
        scope_version: String::new(),
        scope_attrs: Vec::new(),
        attrs: input.attrs,
    })
}

fn parse_object_span(span: &Value, limits: &DatadogLimits) -> Result<TraceRow, PandionError> {
    let mut attrs = Vec::new();
    let error = truthy(span.get("error"));
    attrs_from_object(span.get("meta"), &mut attrs);
    attrs_from_object(span.get("metrics"), &mut attrs);
    parse_tags(span.get("tags"), &mut attrs);
    if let Some(span_type) = span.get("type").and_then(Value::as_str)
        && !span_type.is_empty()
    {
        push_tag(&mut attrs, &format!("dd.span.type:{span_type}"));
    }
    if error {
        attrs.push(Attr {
            key: "error".to_owned(),
            kind: AttrKind::Bool,
            value: "true".to_owned(),
        });
    }
    let name = str_field(span, "name");
    let resource = str_field(span, "resource");
    let service = str_field(span, "service");
    build_row(
        u64_of(span.get("trace_id").or_else(|| span.get("traceId"))),
        u64_of(span.get("span_id").or_else(|| span.get("spanId"))),
        u64_of(span.get("parent_id").or_else(|| span.get("parentId"))),
        RowInput {
            name,
            resource: &resource,
            service: &service,
            start: u64_of(span.get("start")),
            duration: u64_of(span.get("duration")),
            error,
            attrs,
        },
        limits,
    )
}

fn parse_legacy_span(span: &[Value], limits: &DatadogLimits) -> Result<TraceRow, PandionError> {
    let mut attrs = Vec::new();
    if let Some(Value::Object(meta)) = span.get(9) {
        for (key, value) in meta {
            let (kind, text) = crate::common::value_to_text(value);
            attrs.push(Attr {
                key: key.clone(),
                kind,
                value: text,
            });
        }
    }
    if let Some(Value::Object(metrics)) = span.get(10) {
        for (key, value) in metrics {
            let _ = f64_of(Some(value));
            let (kind, text) = crate::common::value_to_text(value);
            attrs.push(Attr {
                key: key.clone(),
                kind,
                value: text,
            });
        }
    }
    let error = truthy(span.get(8));
    if error {
        attrs.push(Attr {
            key: "error".to_owned(),
            kind: AttrKind::Bool,
            value: "true".to_owned(),
        });
    }
    let name = span.get(3).and_then(Value::as_str).unwrap_or("").to_owned();
    let resource = span.get(4).and_then(Value::as_str).unwrap_or("");
    let service = span.get(5).and_then(Value::as_str).unwrap_or("");
    build_row(
        u64_of(span.first()),
        u64_of(span.get(1)),
        u64_of(span.get(2)),
        RowInput {
            name,
            resource,
            service,
            start: u64_of(span.get(6)),
            duration: u64_of(span.get(7)),
            error,
            attrs,
        },
        limits,
    )
}

fn collect_spans(
    value: &Value,
    rows: &mut Vec<TraceRow>,
    limits: &DatadogLimits,
) -> Result<(), PandionError> {
    if let Some(array) = value.as_array() {
        for item in array {
            if item.is_object() {
                rows.push(parse_object_span(item, limits)?);
            } else if let Some(inner) = item.as_array() {
                let nested = inner
                    .first()
                    .is_some_and(|first| first.is_array() || first.is_object());
                if nested {
                    for span in inner {
                        if span.is_object() {
                            rows.push(parse_object_span(span, limits)?);
                        } else if let Some(legacy) = span.as_array() {
                            rows.push(parse_legacy_span(legacy, limits)?);
                        }
                    }
                } else {
                    rows.push(parse_legacy_span(inner, limits)?);
                }
            }
        }
    } else if let Some(object) = value.as_object() {
        if let Some(traces) = object.get("traces") {
            collect_spans(traces, rows, limits)?;
        } else if object.contains_key("trace_id") || object.contains_key("traceId") {
            rows.push(parse_object_span(value, limits)?);
        } else {
            return Err(PandionError::parse("datadog.traces_shape", 0));
        }
    } else {
        return Err(PandionError::parse("datadog.traces_shape", 0));
    }
    Ok(())
}

pub(crate) fn parse_value(
    root: &Value,
    limits: &DatadogLimits,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    let mut rows = Vec::new();
    collect_spans(root, &mut rows, limits)?;
    split_batches(&rows, limits, row_bytes, traces_batch)
}
