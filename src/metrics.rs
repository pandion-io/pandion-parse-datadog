//! Datadog metric payloads (`/api/v2/series`, `/api/v1/series`) -> canonical metrics.

use pandion_core::PandionError;
use pandion_core::schema::{Attr, CanonicalBatch, MetricRow, metrics_batch};
use serde_json::Value;

use crate::common::{
    DatadogLimits, attr_bytes, f64_of, parse_tags, push_attr, service_from_attrs, split_batches,
    str_field,
};

fn row_bytes(row: &MetricRow) -> usize {
    96 + row.name.len()
        + row.description.len()
        + row.unit.len()
        + row.metric_type.len()
        + row.detail_json.len()
        + row.service_name.len()
        + attr_bytes(&row.resource_attrs)
        + attr_bytes(&row.attrs)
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

fn metric_kind(type_value: Option<&Value>) -> (String, i32, Option<bool>) {
    let raw = match type_value {
        Some(Value::Number(number)) => number.as_i64().unwrap_or(0),
        Some(Value::String(text)) => match text.as_str() {
            "count" => 1,
            "rate" => 2,
            "gauge" => 3,
            _ => text.parse().unwrap_or(0),
        },
        _ => 0,
    };
    match raw {
        1 => ("sum".to_owned(), 2, Some(true)),
        2 => ("sum".to_owned(), 1, Some(true)),
        _ => ("gauge".to_owned(), 0, None),
    }
}

fn base_row(
    series: &Value,
    metric_type: &str,
    temporality: i32,
    is_monotonic: Option<bool>,
    attrs: &[Attr],
) -> MetricRow {
    MetricRow {
        name: str_field(series, "metric"),
        description: str_field(series, "description"),
        unit: str_field(series, "unit"),
        metric_type: metric_type.to_owned(),
        temporality,
        is_monotonic,
        start_time_unix_nano: 0,
        time_unix_nano: 0,
        value_type: String::new(),
        value_double: None,
        value_int: None,
        count: None,
        sum: None,
        min: None,
        max: None,
        detail_json: "{}".to_owned(),
        service_name: service_from_attrs(attrs),
        resource_attrs: Vec::new(),
        scope_name: String::new(),
        scope_version: String::new(),
        scope_attrs: Vec::new(),
        attrs: attrs.to_vec(),
    }
}

fn point_rows(
    series: &Value,
    force_histogram: bool,
    limits: &DatadogLimits,
) -> Result<Vec<MetricRow>, PandionError> {
    let mut attrs = Vec::new();
    parse_tags(series.get("tags"), &mut attrs);
    if let Some(source) = series.get("source_type_name").and_then(Value::as_str)
        && !source.is_empty()
    {
        push_attr(
            &mut attrs,
            "source_type_name",
            &Value::String(source.to_owned()),
        );
    }
    if let Some(interval) = series.get("interval") {
        push_attr(&mut attrs, "interval", interval);
    }
    if let Some(host) = series.get("host").and_then(Value::as_str)
        && !host.is_empty()
    {
        push_attr(&mut attrs, "host", &Value::String(host.to_owned()));
    }
    if let Some(resources) = series.get("resources").and_then(Value::as_array) {
        let mut resource_key = String::new();
        for resource in resources {
            let kind = str_field(resource, "type");
            let name = resource.get("name").cloned().unwrap_or(Value::Null);
            if !kind.is_empty() {
                resource_key.clear();
                resource_key.push_str("resource.");
                resource_key.push_str(&kind);
                push_attr(&mut attrs, &resource_key, &name);
            }
        }
    }
    if let Some(raw_type) = series.get("type") {
        let text = match raw_type {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        push_attr(&mut attrs, "dd.metric_type", &Value::String(text));
    }
    if attrs.len() > limits.max_attributes_per_record {
        return Err(PandionError::limit("datadog.attribute_limit"));
    }
    let (mut metric_type, temporality, is_monotonic) = metric_kind(series.get("type"));
    if force_histogram {
        "histogram".clone_into(&mut metric_type);
    }
    let Some(points) = series.get("points").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut rows = Vec::new();
    for point in points {
        let Some(pair) = point.as_array() else {
            continue;
        };
        let time = timestamp_nanos(pair.first());
        let value = pair.get(1);
        match value {
            Some(Value::Array(values)) => {
                let numbers: Vec<f64> = values.iter().map(|v| f64_of(Some(v))).collect();
                let mut row = base_row(series, "histogram", temporality, None, &attrs);
                row.time_unix_nano = time;
                row.start_time_unix_nano = time;
                row.count = Some(numbers.len() as u64);
                row.sum = Some(numbers.iter().sum());
                row.min = numbers.iter().copied().reduce(f64::min);
                row.max = numbers.iter().copied().reduce(f64::max);
                row.detail_json = serde_json::json!({ "values": numbers }).to_string();
                rows.push(row);
            }
            Some(Value::Number(number)) => {
                let mut row = base_row(series, &metric_type, temporality, is_monotonic, &attrs);
                row.time_unix_nano = time;
                row.start_time_unix_nano = time;
                "double".clone_into(&mut row.value_type);
                row.value_double = number.as_f64();
                rows.push(row);
            }
            Some(Value::String(text)) => {
                let mut row = base_row(series, &metric_type, temporality, is_monotonic, &attrs);
                row.time_unix_nano = time;
                row.start_time_unix_nano = time;
                "double".clone_into(&mut row.value_type);
                row.value_double = text.parse().ok();
                rows.push(row);
            }
            _ => {}
        }
    }
    Ok(rows)
}

pub(crate) fn parse_value(
    root: &Value,
    limits: &DatadogLimits,
) -> Result<Vec<CanonicalBatch>, PandionError> {
    let mut rows = Vec::new();
    let object = root
        .as_object()
        .ok_or(PandionError::parse("datadog.metrics_shape", 0))?;
    for key in ["series"] {
        if let Some(Value::Array(series)) = object.get(key) {
            for item in series {
                rows.extend(point_rows(item, false, limits)?);
            }
        }
    }
    for key in ["distributionPoints", "sketches"] {
        if let Some(Value::Array(series)) = object.get(key) {
            for item in series {
                rows.extend(point_rows(item, true, limits)?);
            }
        }
    }
    if rows.is_empty() && !object.contains_key("series") {
        return Err(PandionError::parse("datadog.metrics_shape", 0));
    }
    split_batches(&rows, limits, row_bytes, metrics_batch)
}
